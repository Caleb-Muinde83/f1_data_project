WITH raw_laps AS (
    SELECT * FROM {{ source('openf1_raw', 'laps') }}
),
renamed_and_casted AS (
    SELECT
        CAST(session_key AS {{ f1_type('int') }}) AS session_key,
        CAST(meeting_key AS {{ f1_type('int') }}) AS meeting_key,
        CAST(driver_number AS {{ f1_type('int') }}) AS driver_number,

        CAST(lap_number AS {{ f1_type('int') }}) AS lap_number,
        -- Lap start time: the key that lets weather, position, gaps and telemetry be aligned to a lap
        CAST(date_start AS {{ f1_type('timestamp') }}) AS date_start,
        {{ f1_try_cast_fn() }}(lap_duration AS {{ f1_type('double') }}) AS lap_duration,

        {{ f1_try_cast_fn() }}(duration_sector_1 AS {{ f1_type('double') }}) AS duration_sector_1,
        {{ f1_try_cast_fn() }}(duration_sector_2 AS {{ f1_type('double') }}) AS duration_sector_2,
        {{ f1_try_cast_fn() }}(duration_sector_3 AS {{ f1_type('double') }}) AS duration_sector_3,

        -- Speed trap readings (km/h): intermediate 1, intermediate 2, and the finish-line speed trap
        {{ f1_try_cast_fn() }}(i1_speed AS {{ f1_type('int') }}) AS speed_trap_i1,
        {{ f1_try_cast_fn() }}(i2_speed AS {{ f1_type('int') }}) AS speed_trap_i2,
        -- st_speed is the speed at the speed trap (a point on a straight, per OpenF1's docs), NOT a finish-line reading: named like speed_trap_i1/i2
        {{ f1_try_cast_fn() }}(st_speed AS {{ f1_type('int') }}) AS speed_trap_st,

        segments_sector_1,
        segments_sector_2,
        segments_sector_3,

        COALESCE(is_pit_out_lap, FALSE) AS is_pit_out_lap
    FROM raw_laps
    WHERE driver_number IS NOT NULL
),
deduplicated_laps AS (
    -- First, filter out exact duplicate lap numbers
    SELECT * FROM renamed_and_casted
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY session_key, driver_number, lap_number 
        ORDER BY date_start ASC
    ) = 1
)
-- Finally, filter out chronological anomalies using LAG
SELECT * 
FROM deduplicated_laps
QUALIFY LAG(date_start) OVER (
    PARTITION BY session_key, driver_number 
    ORDER BY lap_number
) IS NULL 
OR date_start > LAG(date_start) OVER (
    PARTITION BY session_key, driver_number 
    ORDER BY lap_number
)