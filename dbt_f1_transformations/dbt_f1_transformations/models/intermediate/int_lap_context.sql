{#
  One row per driver per lap, enriched with everything a race engineer needs on one line:
  stint/tyre, pit flags, track status, weather at lap start, position and gaps at lap start/end,
  and pace-normalisation flags (representative lap, fuel-corrected time, deltas).
  Every time-based alignment uses an ASOF join (via the portable f1_asof_join macro): "the latest reading at or before this moment".
#}
WITH laps AS (
    SELECT
        CAST(session_key AS INTEGER) AS session_key,
        CAST(meeting_key AS INTEGER) AS meeting_key,
        CAST(driver_number AS INTEGER) AS driver_number,
        CAST(lap_number AS INTEGER) AS lap_number,
        date_start,
        lap_duration,
        duration_sector_1,
        duration_sector_2,
        duration_sector_3,
        speed_trap_i1,
        speed_trap_i2,
        speed_trap_st,
        segments_sector_1,
        segments_sector_2,
        segments_sector_3,
        is_pit_out_lap
    FROM {{ ref('stg_laps') }}
),

calculated_laps AS (
    SELECT
        *,
        COALESCE(
            LEAD(date_start) OVER (PARTITION BY session_key, driver_number ORDER BY lap_number),
            {{ f1_ts_add_seconds('date_start', 'lap_duration') }}
        ) AS lap_end_ts,
        MAX(lap_number) OVER (PARTITION BY session_key) AS session_lap_count
    FROM laps
),

sessions AS (
    SELECT 
        CAST(session_key AS INTEGER) AS session_key, 
        session_type, 
        session_name, 
        year 
    FROM {{ ref('stg_sessions') }}
),

stints AS (
    SELECT
        CAST(session_key AS INTEGER) AS session_key,
        CAST(driver_number AS INTEGER) AS driver_number,
        CAST(stint_number AS INTEGER) AS stint_number,
        tyre_compound,
        CAST(tyre_age_at_start AS INTEGER) AS tyre_age_at_start,
        CAST(lap_start AS INTEGER) AS lap_start,
        CAST(lap_end AS INTEGER) AS lap_end
    FROM {{ ref('stg_stints') }}
),

pit_laps AS (
    SELECT
        CAST(session_key AS INTEGER) AS session_key,
        CAST(driver_number AS INTEGER) AS driver_number,
        CAST(lap_number AS INTEGER) AS lap_number,
        MIN(pit_timestamp) AS pit_timestamp,
        MAX(lane_duration) AS pit_lane_time_seconds
    FROM {{ ref('stg_pit') }}
    GROUP BY 1, 2, 3
),

with_stint_and_pit AS (
    SELECT
        l.*,
        s.session_type,
        s.session_name,
        s.year,
        st.stint_number,
        st.tyre_compound,
        st.tyre_age_at_start + (l.lap_number - st.lap_start) AS tyre_age_this_lap,
        (p.lap_number IS NOT NULL) AS has_pit_record,
        p.pit_lane_time_seconds,
        p.pit_timestamp
    FROM calculated_laps l
    LEFT JOIN sessions s ON l.session_key = s.session_key
    LEFT JOIN stints st
        ON l.session_key = st.session_key
        AND l.driver_number = st.driver_number
        AND l.lap_number BETWEEN st.lap_start AND st.lap_end
    LEFT JOIN pit_laps p
        ON l.session_key = p.session_key
        AND l.driver_number = p.driver_number
        AND l.lap_number = p.lap_number
    -- Deduplicate laps that fall exactly on the overlap boundary of two stints
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY l.session_key, l.driver_number, l.lap_number 
        ORDER BY st.stint_number DESC
    ) = 1
),

-- Out-laps come from the API flag (is_pit_out_lap). In a race the pit table's lap is the IN-lap, so "the lap after a pit record" was also the out-lap. In
-- practice and qualifying OpenF1 attaches the pit record to the OUT-lap (the garage lap), so that rule flagged every PUSH lap as an out-lap and the
-- driver's median "clean" lap became a 112 to 131 s cool-down lap. The pit-table rule is therefore only a fallback for drivers with no API flag at all.
-- In-laps: a pit record on a lap that is not itself an API out-lap, or the lap before an API out-lap.
with_out_lap AS (
    SELECT
        *,
        (COALESCE(is_pit_out_lap, FALSE)
         OR (MAX(CASE WHEN is_pit_out_lap THEN 1 ELSE 0 END) OVER (PARTITION BY session_key, driver_number) = 0
             AND COALESCE(LAG(has_pit_record) OVER (PARTITION BY session_key, driver_number ORDER BY lap_number), FALSE))) AS is_out_lap,
        ((has_pit_record AND NOT COALESCE(is_pit_out_lap, FALSE))
         OR COALESCE(LEAD(is_pit_out_lap) OVER (PARTITION BY session_key, driver_number ORDER BY lap_number), FALSE)) AS is_in_lap
    FROM with_stint_and_pit
),

track_status_periods AS (
    SELECT
        CAST(session_key AS INTEGER) AS session_key,
        period_start,
        period_end,
        severity_rank
    FROM {{ ref('int_track_status_periods') }}
),

lap_track_status AS (
    SELECT
        l.session_key, l.driver_number, l.lap_number,
        MIN(p.severity_rank) AS worst_rank
    FROM with_out_lap l
    JOIN track_status_periods p
        ON l.session_key = p.session_key
        AND p.period_start <= l.lap_end_ts
        AND p.period_end >= l.date_start
    GROUP BY 1, 2, 3
),

race_control AS (
    SELECT
        CAST(session_key AS INTEGER) AS session_key,
        race_control_timestamp,
        flag
    FROM {{ ref('stg_race_control') }}
),

lap_yellow AS (
    SELECT DISTINCT l.session_key, l.driver_number, l.lap_number
    FROM with_out_lap l
    JOIN race_control rc
        ON l.session_key = rc.session_key
        AND rc.race_control_timestamp >= l.date_start
        AND rc.race_control_timestamp < l.lap_end_ts
    WHERE upper(rc.flag) IN ('YELLOW', 'DOUBLE YELLOW')
),

spine AS (
    SELECT 
        CAST(session_key AS INTEGER) AS session_key, 
        CAST(driver_number AS INTEGER) AS driver_number, 
        CAST(lap_number AS INTEGER) AS lap_number, 
        date_start AS lap_start_ts, 
        lap_end_ts 
    FROM with_out_lap
),

stg_weather_clean AS (
    SELECT 
        CAST(session_key AS INTEGER) AS session_key,
        weather_timestamp,
        air_temperature,
        track_temperature,
        humidity,
        wind_speed,
        rainfall_flag
    FROM {{ ref('stg_weather') }}
),

stg_position_clean AS (
    SELECT 
        CAST(session_key AS INTEGER) AS session_key,
        CAST(driver_number AS INTEGER) AS driver_number,
        position_timestamp,
        position
    FROM {{ ref('stg_position') }}
),

stg_intervals_clean AS (
    SELECT 
        CAST(session_key AS INTEGER) AS session_key,
        CAST(driver_number AS INTEGER) AS driver_number,
        interval_timestamp,
        gap_to_leader_raw,
        interval_raw
    FROM {{ ref('stg_intervals') }}
),

weather_at_start AS (
    {{ f1_asof_join(left='spine', right='stg_weather_clean', on=['session_key'], left_ts='lap_start_ts', right_ts='weather_timestamp',
        left_cols=['session_key', 'driver_number', 'lap_number', 'lap_start_ts'],
        right_cols=['weather_timestamp', 'air_temperature', 'track_temperature', 'humidity', 'wind_speed', 'rainfall_flag']) }}
),

position_at_start AS (
    {{ f1_asof_join(left='spine', right='stg_position_clean', on=['session_key', 'driver_number'], left_ts='lap_start_ts', right_ts='position_timestamp',
        left_cols=['session_key', 'driver_number', 'lap_number', 'lap_start_ts'], right_cols=['position AS position_start']) }}
),

position_at_end AS (
    {{ f1_asof_join(left='spine', right='stg_position_clean', on=['session_key', 'driver_number'], left_ts='lap_end_ts', right_ts='position_timestamp',
        left_cols=['session_key', 'driver_number', 'lap_number', 'lap_end_ts'], right_cols=['position AS position_end']) }}
),

gaps_at_end AS (
    {{ f1_asof_join(left='spine', right='stg_intervals_clean', on=['session_key', 'driver_number'], left_ts='lap_end_ts', right_ts='interval_timestamp',
        left_cols=['session_key', 'driver_number', 'lap_number', 'lap_end_ts'], right_cols=['gap_to_leader_raw', 'interval_raw']) }}
),

enriched AS (
    SELECT
        l.*,
        CASE ts.worst_rank WHEN 1 THEN 'RED' WHEN 2 THEN 'SC' WHEN 3 THEN 'VSC' END AS neutralisation_status,
        (y.lap_number IS NOT NULL) AS has_yellow_flag,
        w.weather_timestamp,
        w.air_temperature,
        w.track_temperature,
        w.humidity,
        w.wind_speed,
        w.rainfall_flag,
        ps.position_start,
        pe.position_end,
        {{ f1_try_cast_fn() }}(g.gap_to_leader_raw AS {{ f1_type('double') }}) AS gap_to_leader_end_seconds,
        {{ f1_try_cast_fn() }}(g.interval_raw AS {{ f1_type('double') }}) AS gap_to_car_ahead_end_seconds,
        COALESCE(g.gap_to_leader_raw LIKE '+%LAP%', FALSE) AS is_lapped_at_lap_end
    FROM with_out_lap l
    LEFT JOIN lap_track_status ts
        ON l.session_key = ts.session_key AND l.driver_number = ts.driver_number AND l.lap_number = ts.lap_number
    LEFT JOIN lap_yellow y
        ON l.session_key = y.session_key AND l.driver_number = y.driver_number AND l.lap_number = y.lap_number
    LEFT JOIN weather_at_start w
        ON l.session_key = w.session_key AND l.driver_number = w.driver_number AND l.lap_number = w.lap_number
    LEFT JOIN position_at_start ps
        ON l.session_key = ps.session_key AND l.driver_number = ps.driver_number AND l.lap_number = ps.lap_number
    LEFT JOIN position_at_end pe
        ON l.session_key = pe.session_key AND l.driver_number = pe.driver_number AND l.lap_number = pe.lap_number
    LEFT JOIN gaps_at_end g
        ON l.session_key = g.session_key AND l.driver_number = g.driver_number AND l.lap_number = g.lap_number
),

{# RESTART LAPS. The laps right after a neutralisation ends are not representative either: the field is bunched, tyres and brakes are cold and
   the drivers are warming them up (real data, Shanghai 2026: three slow laps after a restart turned a flat stint into a -0.07 s/lap 'improvement'
   under a least-squares fit). The period is labelled SC up to the lap in which 'in this lap' is issued, so the laps that follow are labelled GREEN.
   A lap is a restart lap when it is not neutralised itself but one of this driver's previous `restart_laps_excluded` laps was. It keeps its
   track_status (GREEN), it is only kept out of the clean/representative laps. Set the variable to 0 to switch it off. The frame counts this
   driver's lap ROWS, which equals laps because every lap of a driver has a row. #}
{% set restart_k = var('restart_laps_excluded', 2) | int %}
with_restart AS (
    SELECT
        *,
        {% if restart_k > 0 -%}
        (neutralisation_status IS NULL
         AND COALESCE(MAX(CASE WHEN neutralisation_status IS NOT NULL THEN 1 ELSE 0 END)
                      OVER (PARTITION BY session_key, driver_number ORDER BY lap_number ROWS BETWEEN {{ restart_k }} PRECEDING AND 1 PRECEDING), 0) = 1)
        {%- else -%}
        FALSE
        {%- endif %} AS is_restart_lap
    FROM enriched
),

flagged AS (
    SELECT
        *,
        COALESCE(neutralisation_status, CASE WHEN has_yellow_flag THEN 'YELLOW' END, 'GREEN') AS track_status,
        (lap_number = 1) AS is_first_lap,
        (lap_duration IS NOT NULL AND lap_duration > 0
            AND NOT is_in_lap AND NOT is_out_lap AND lap_number > 1 AND NOT is_restart_lap
            AND neutralisation_status IS NULL AND NOT has_yellow_flag) AS is_clean_candidate
    FROM with_restart
),

with_medians AS (
    SELECT
        *,
        {{ f1_median_over('CASE WHEN is_clean_candidate THEN lap_duration END', 'session_key, driver_number') }} AS driver_median_clean_lap_seconds
    FROM flagged
)

SELECT
    session_key, meeting_key, driver_number, lap_number,
    session_type, session_name, year,
    date_start AS lap_start_ts,
    lap_end_ts,
    lap_duration AS lap_time_seconds,
    duration_sector_1, duration_sector_2, duration_sector_3,
    speed_trap_i1, speed_trap_i2, speed_trap_st,
    stint_number, tyre_compound, tyre_age_this_lap,
    is_first_lap, is_in_lap, is_out_lap, is_restart_lap, pit_lane_time_seconds,
    track_status, neutralisation_status, has_yellow_flag,
    (track_status = 'GREEN') AS is_green_flag_lap,
    weather_timestamp, air_temperature, track_temperature, humidity, wind_speed,
    (COALESCE(rainfall_flag, 0) > 0) AS is_raining_at_lap_start,
    position_start, position_end,
    gap_to_leader_end_seconds, gap_to_car_ahead_end_seconds, is_lapped_at_lap_end,
    driver_median_clean_lap_seconds,
    (is_clean_candidate AND lap_duration <= driver_median_clean_lap_seconds * {{ var('representative_lap_threshold') }}) AS is_representative_lap,
    CASE
        WHEN session_type IN ('Race', 'Sprint') AND lap_duration IS NOT NULL
        THEN lap_duration - {{ var('fuel_effect_seconds_per_lap') }} * (session_lap_count - lap_number)
    END AS fuel_corrected_lap_time_seconds,
    lap_duration - driver_median_clean_lap_seconds AS delta_to_driver_median_seconds,
    {# Cumulative race time = elapsed time at the END of the lap, measured from the first car to finish lap 1. It is built from lap END timestamps
       (the next lap's start, or start + duration for a final lap), NOT from a running SUM of durations: OpenF1 often has no lap-1 duration/start, and
       SUM silently skipped such laps, putting that driver ~100 s 'ahead' for the whole race; it also froze a retiring car's clock. A lap with no
       end timestamp (a retiring car's unfinished last lap) has no cumulative time. #}
    ({{ f1_epoch_ms('lap_end_ts') }}
       - COALESCE(MIN(CASE WHEN lap_number = 1 THEN {{ f1_epoch_ms('lap_end_ts') }} END) OVER (PARTITION BY session_key),
                  MIN({{ f1_epoch_ms('lap_end_ts') }}) OVER (PARTITION BY session_key))) / 1000.0 AS cumulative_race_time_seconds
FROM with_medians