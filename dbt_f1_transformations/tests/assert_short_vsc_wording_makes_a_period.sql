{{ config(enabled = (target.name == 'ci')) }}
-- CI only: fixture race 9003 announces a VSC at lap 10 with the 2026 wording ('VSC DEPLOYED', no ending message). It must become a VSC period, capped (unclosed).
-- Fails when the short wording is not recognised (the 2026 Montreal VSCs produced no period at all and every car looked to be on a green-flag lap).
SELECT 1 AS missing
WHERE NOT EXISTS (
    SELECT 1 FROM {{ ref('int_track_status_periods') }} p
    JOIN {{ ref('stg_race_control') }} rc ON rc.session_key = p.session_key AND rc.message = 'VSC DEPLOYED' AND rc.race_control_timestamp = p.period_start
    WHERE p.session_key = 9003 AND p.track_status = 'VSC' AND p.is_unclosed
)
