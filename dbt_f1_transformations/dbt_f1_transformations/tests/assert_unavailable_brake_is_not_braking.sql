-- A brake of 104 is the raw feed's 'no data' code (like the throttle's 104). It must not count as braking: for every lap that contains one,
-- braking_fraction must equal the share of braking among the samples that DO carry a brake value, and a lap whose every brake reading is
-- 'no data' has no fraction at all. Only laps with such a reading are inspected, so the scan of the big telemetry table stays a filtered one.
WITH sentinel_laps AS (
    SELECT DISTINCT session_key, driver_number, lap_number
    FROM {{ ref('fct_telemetry') }}
    WHERE brake > 100 AND lap_number IS NOT NULL AND {{ in_scope('session_key') }}
),
expected AS (
    SELECT t.session_key, t.driver_number, t.lap_number,
           AVG(CASE WHEN t.brake <= 100 THEN CAST((t.brake > 0) AS INTEGER) END) AS expected_fraction
    FROM {{ ref('fct_telemetry') }} t
    JOIN sentinel_laps l ON t.session_key = l.session_key AND t.driver_number = l.driver_number AND t.lap_number = l.lap_number
    GROUP BY 1, 2, 3
)
SELECT s.session_key, s.driver_number, s.lap_number, s.braking_fraction, e.expected_fraction
FROM {{ ref('fct_telemetry_lap_summary') }} s
JOIN expected e ON s.session_key = e.session_key AND s.driver_number = e.driver_number AND s.lap_number = e.lap_number
WHERE (s.braking_fraction IS NULL) <> (e.expected_fraction IS NULL)
   OR ABS(s.braking_fraction - e.expected_fraction) > 0.000001
