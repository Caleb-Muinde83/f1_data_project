{{ config(enabled = (target.name == 'ci')) }}
-- CI only: fixture race 9002 ends with 'RED FLAG - RACE SUSPENDED' carrying NO flag value, as the 2026 feed does. It must become a RED period starting at that message
-- (it was not recognised, so red-flag stops looked like green or SC stops). Fails when no such period exists.
SELECT 1 AS missing
WHERE NOT EXISTS (
    SELECT 1 FROM {{ ref('int_track_status_periods') }} p
    JOIN {{ ref('stg_race_control') }} rc ON rc.session_key = p.session_key AND rc.message = 'RED FLAG - RACE SUSPENDED' AND rc.race_control_timestamp = p.period_start
    WHERE p.session_key = 9002 AND p.track_status = 'RED'
)
