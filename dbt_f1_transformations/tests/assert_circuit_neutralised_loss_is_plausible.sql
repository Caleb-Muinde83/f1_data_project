-- The typical time lost in a stop under SC/VSC must stay below the plausibility cap: a red-flag stop (1,200-2,500 s in the pit lane) in the median once made it 1,900 s.
SELECT circuit_key, median_neutralised_time_lost_seconds
FROM {{ ref('fct_pit_loss_by_circuit') }}
WHERE median_neutralised_time_lost_seconds > {{ var('max_plausible_pit_lane_seconds', 180) }}
UNION ALL
SELECT circuit_key, median_neutralised_time_lost_seconds
FROM {{ ref('fct_pit_loss_asof') }}
WHERE median_neutralised_time_lost_seconds > {{ var('max_plausible_pit_lane_seconds', 180) }}
