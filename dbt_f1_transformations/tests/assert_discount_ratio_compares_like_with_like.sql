-- neutralisation_discount_ratio = 1 - neutralised median / green median, BOTH measured against the field (time_lost_vs_field_seconds). A ratio that exists without a field-relative
-- green median, or that differs from that formula, mixes baselines (it once divided a field-relative figure by one relative to the stopper's own pace).
SELECT 'by_circuit' AS model, {{ f1_cast('circuit_key', 'string') }} AS k, neutralisation_discount_ratio
FROM {{ ref('fct_pit_loss_by_circuit') }}
WHERE neutralisation_discount_ratio IS NOT NULL
  AND (median_green_time_lost_vs_field_seconds IS NULL
       OR ABS(neutralisation_discount_ratio - (1 - median_neutralised_time_lost_seconds / NULLIF(median_green_time_lost_vs_field_seconds, 0))) > 1e-9)
UNION ALL
SELECT 'asof', {{ f1_cast('as_of_session_key', 'string') }}, neutralisation_discount_ratio
FROM {{ ref('fct_pit_loss_asof') }}
WHERE neutralisation_discount_ratio IS NOT NULL
  AND (median_green_time_lost_vs_field_seconds IS NULL
       OR ABS(neutralisation_discount_ratio - (1 - median_neutralised_time_lost_seconds / NULLIF(median_green_time_lost_vs_field_seconds, 0))) > 1e-9)
