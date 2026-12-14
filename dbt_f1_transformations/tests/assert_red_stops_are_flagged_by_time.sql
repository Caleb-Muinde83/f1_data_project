-- Every stop whose pit entry lies inside a red-flag period (60 s of slack before it) must be flagged is_red_flag_stop, whatever the lap-level status says.
SELECT p.session_key, p.driver_number, p.lap_number, p.pit_timestamp
FROM {{ ref('fct_pit_stops') }} p
JOIN {{ ref('int_track_status_periods') }} r ON r.session_key = p.session_key AND r.track_status = 'RED'
 AND {{ f1_epoch_ms('p.pit_timestamp') }} >= {{ f1_epoch_ms('r.period_start') }} - 60000
 AND {{ f1_epoch_ms('p.pit_timestamp') }} <= {{ f1_epoch_ms('r.period_end') }}
WHERE NOT p.is_red_flag_stop
