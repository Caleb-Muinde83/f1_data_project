{{ config(enabled = (target.name == 'ci')) }}
-- CI only: fixture race 9002 has a red flag at minute 30 (flag RED) that a TRACK CLEAR closes at minute 32, and a second red flag at minute 40 that ends at its restart at minute 43.
-- The first period must end at the TRACK CLEAR (no restart comes before the next red flag), not stretch to the later restart. Fails when it does, or when the period is missing.
SELECT 1 AS missing
WHERE NOT EXISTS (
    SELECT 1 FROM {{ ref('int_track_status_periods') }} p
    JOIN {{ ref('stg_race_control') }} a ON a.session_key = p.session_key AND a.message = 'RED FLAG' AND a.race_control_timestamp = p.period_start
    JOIN {{ ref('stg_race_control') }} b ON b.session_key = p.session_key AND b.message = 'TRACK CLEAR' AND b.race_control_timestamp = p.period_end
    WHERE p.session_key = 9002 AND p.track_status = 'RED'
)
