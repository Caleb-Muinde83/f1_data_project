{{ config(severity='warn') }}
-- A stop under an SC/VSC should cost LESS than a green-flag stop (the pit lane is slow but so is the whole field): a circuit with 10+ neutralised stops whose neutralised median
-- is above its green median has a measurement problem (before the field-relative figure the ratio was negative at nearly every circuit).
SELECT circuit_key, neutralised_stops, median_green_time_lost_seconds, median_neutralised_time_lost_seconds, neutralisation_discount_ratio
FROM {{ ref('fct_pit_loss_by_circuit') }}
WHERE neutralised_stops >= 10 AND neutralisation_discount_ratio < 0
