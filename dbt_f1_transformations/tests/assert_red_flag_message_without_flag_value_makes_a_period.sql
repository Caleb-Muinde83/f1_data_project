{{ config(enabled = (target.name == 'ci')) }}
-- CI only: fixture race 9002 ends with 'RED FLAG - RACE SUSPENDED' carrying NO flag value (the 2026 feed), a 'TRACK CLEAR' two minutes after it (still suspended) and
-- 'SESSION STARTED' two minutes after that. It must become a RED period that starts at the message and ENDS AT THE RESTART, not at the TRACK CLEAR
-- (real data, 11353: a 13:05 red flag that resumed at 13:33 was closed at 13:08). Fails when no such period exists.
SELECT 1 AS missing
WHERE NOT EXISTS (
    SELECT 1 FROM {{ ref('int_track_status_periods') }} p
    JOIN {{ ref('stg_race_control') }} a ON a.session_key = p.session_key AND a.message = 'RED FLAG - RACE SUSPENDED' AND a.race_control_timestamp = p.period_start
    JOIN {{ ref('stg_race_control') }} b ON b.session_key = p.session_key AND b.message = 'SESSION STARTED' AND b.race_control_timestamp = p.period_end
    WHERE p.session_key = 9002 AND p.track_status = 'RED'
)
