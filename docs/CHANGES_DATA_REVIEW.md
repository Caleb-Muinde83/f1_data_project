# Data-correctness review of the Dash4 run (session 11245, Shanghai 2026): fixes in this change set

Source: a review of the dashboard screenshots, the handbook and the dbt/dashboard code, followed by diagnostic queries on the real warehouse
(`diag_11245_output.txt`, `diag_decisions*_output.txt`). Every number quoted below comes from those outputs.

## What changed, and why

| # | Change | Evidence | Files |
|---|---|---|---|
| 1 | **Pit lane time reads `lane_duration`** (falls back to `pit_duration`); new `stationary_time_seconds` from `stop_duration` | OpenF1 removes `pit_duration` at the end of the 2026 season. In the raw 2026 pit rows `lane_duration == pit_duration` (19/19) and `stop_duration` is present except one stop | `stg_pit`, `int_lap_context`, `fct_pit_stops`, `schema.yml`, `generate_fixtures.py`, dashboard pit tables/captions |
| 2 | **Brake `104` is "no data", not braking** in `fct_telemetry_lap_summary` (`braking_fraction`, `braking_zone_count`) | 104 is the only out-of-range brake/throttle value (517,268 brake samples across 5 sessions). Race 11245 showed 26.5% braking; excluding 104 gives ~20.2% | `fct_telemetry_lap_summary`, new test `assert_unavailable_brake_is_not_braking`, fixtures gain a 104 block |
| 3 | **Retired-driver crash fixed** (`IndexError` in `fit_diagnostics`); the stint projection no longer goes empty on the retirement lap | The retirement lap has a NULL `stint_number`; `NaN == NaN` selected nothing | `insights.py` (`_current_stint`), tests |
| 4 | **Penalty alerts show only the focus driver's penalties** | OCO's lap-37 penalty appeared on VER's alerts with no name | `insights.engineering_alerts`, `data.penalties` (adds `driver_number`) |
| 5 | **Column renamed `speed_trap_finish` -> `speed_trap_st`** | OpenF1 `st_speed` is the speed at the speed trap, not a finish-line reading. No consumer outside the repo (confirmed by the owner) | `stg_laps`, `int_lap_context`, `fct_lap_performance`, `fct_fastest_laps`, `semantic_models.yml`, `data.py`, handbook listings |
| 6 | **Leakage-safe marts** `fct_safety_car_hazard_asof`, `fct_pit_loss_asof`; dashboard and simulator read them | The all-races marts include the analysed race and later rounds. Shanghai 2026, SC in 30 laps: 33.8% (all races) vs 31.8% (before the race); VSC 15.9% vs 20.7%. Pit loss 24.741 s vs 24.559 s | two new models + 3 tests, `calibrate.py`, `data.py`, simulator and the three scientist pages |

## Facts established during the review (no code change needed)

* The 2024 Shanghai race really had **two** separate safety-car deployments (23-26 and 27-31); the duplicate row was not a bug.
* Lap 9 stops are flagged `is_under_neutralisation` because their out-lap is under SC; they were green stops (made ~30 s before the SC). Correct by definition.
* `race_control.lap_number` is the **race (leader's) lap**, consistent with the time-window lap in every row checked. OCO's penalty "served lap 51" is the
  announcement (3 min 47 s after the 47 s stop on his lap 46, 26.9 s of it stationary). A labelling issue only.
* HAD's compounds were correct (HARD, HARD). PIA's missing qualifying compound is a gap in OpenF1's own `stints` (stints 3-5, laps 7-17, absent).
* NOR, PIA, BOR and ALB did not start (DNS); the 15 classified drivers are correct.
* The qualifying-map gap is real frozen telemetry (six runs of 8+ identical speed/gear samples on VER lap 19), masked correctly.

## Not changed in this set (still open; see the review register)

Restart lap after an SC counted as clean; row-based rolling average; DNS drivers in stint charts; `time_lost_seconds` shown for neutralised stops;
degradation caption ("includes fuel" - the code fuel-corrects); extrapolated "fresh tyre pace"; undercut contests with slow stops; projection floor;
finishing-position bias; corner averages in qualifying; reference-lap choice for maps/corners; `fct_telemetry_distance_trace.max_brake` still
treats a non-frozen 104 as braking (5 of 350 samples on the checked lap; fixing it means rebuilding the 83M-row trace, deliberately left out);
documentation counts.

## How to apply

```bash
# 1. new/changed models (the two as-of marts, pit models, renamed column)
cd dbt_f1_transformations
dbt build --profiles-dir . --target dev --select stg_pit+ stg_laps+ fct_safety_car_hazard_asof fct_pit_loss_asof
# (downstream telemetry incrementals load only sessions they do not hold yet, so this does not rescan telemetry)

# 2. brake fix: pilot on ONE session first, time it, then rebuild just that model
dbt run --profiles-dir . --target dev --select fct_telemetry_lap_summary --vars '{session_keys: [11245]}'
#    check: avg braking_fraction of 11245 falls from ~0.265 to ~0.20 (the pooled figure is 0.2022)
dbt run --profiles-dir . --target dev --select fct_telemetry_lap_summary --full-refresh
dbt test --profiles-dir . --target dev --select fct_telemetry_lap_summary assert_unavailable_brake_is_not_braking
```

## Team radio panel (Engineer, During race)

Session 11245 has **no team-radio clips in OpenF1's data** (0 rows), so "No transcripts, enable transcribe_radio" was misleading: transcription was not the
blocker. The panel now says which case applies (no clips / clips but none transcribed / transcribed), is badged ESTIMATED (speech-to-text is a model's
reading), and says it shows all drivers. Context from `diag_radio_output.txt`: radio is much sparser from 2025 (about 30 clips per race, against about 120 in
2023-24); 17,649 clips overall; 427 transcript files already exist in the raw folder but `enable_radio_transcripts` is off in the warehouse build.

## Open finding: red-flag stops are not recognised as neutralised (pre-existing, not changed here)

203 pit stops in 16 sessions have an implausible lane time (155-2,486 s); every one is in a session with a red flag. 78 of them are counted as GREEN
stops and feed the pit-loss medians. At two circuits (keys 22 and 55) the median green time lost moves by about 1.0-1.2 s (20.957 vs 19.958 s and
25.074 vs 23.909 s) when they are excluded; at Shanghai nothing changes. Two causes were found in `diag_redflag_output.txt`:

* **2026 feed**: the red flag arrives only as a text message ("RED FLAG - RACE SUSPENDED", category Other, flag NULL), so `int_track_status_periods`
  (which keys on `flag = 'RED'`) derives no RED period (sessions 11353 and 11299; 11361 has only an SC period).
* **2024 feed** (sessions 9496, 9523): a RED period IS derived (RED FLAG to TRACK CLEAR), but the cars are released 10-25 minutes after TRACK CLEAR
  and the stops are logged on exit, after the period has ended.

## Verification status

Run on the real warehouse (Dec 2026): `dbt build` of the changed models (80 pass, 2 pre-existing warnings), as-of values match the diagnostics
(SC 0.3178 / VSC 0.2068 at 30 laps, 2 races; pit loss 49 stops, 24.559 s), the brake rebuild (462 sessions, 12 chunks, 6.6 min; row count unchanged,
11245 braking fraction 0.2650 -> 0.2032; guard test passes), and the dashboard pages (screenshots: as-of hazard legend "2 races", simulator provenance
"as of session 11245", pit-stop table with stationary time, `speed_trap_st`, no OCO penalty under VER, lower braking fractions).

Run on the CI fixture warehouse: `dbt build --target ci` 151 pass, 1 warn (`assert_race_results_have_laps`, severity warn); `analytics/tests` and
`dashboards/tests` failed in 3 places that were fixed afterwards (a legacy-table column the test fixture does not have, and a test that still expected the
old leakage warning). Those fixes are verified only by reasoning, SQLite and by compiling: re-run the two pytest suites.

Also verified outside the real engines: the four insights unit tests fail on the old code (same `IndexError`) and pass on the new; both as-of models match
the original models and an independent reference in SQLite.


## Batch C (applied after the review above)

| Item | Change | Where |
|---|---|---|
| Restart-lap exclusion | `is_restart_lap` (var `restart_laps_excluded`, default 2) keeps the laps after an SC/VSC/red out of clean and representative laps, the slow-lap alerts and the anomaly screen | `int_lap_context`, `fct_lap_performance`, `insights.py` |
| Row-based rolling average | rolling window is `window` laps on the full lap axis; the line is drawn only on laps that have a clean time | `charts/performance.py` |
| DNS drivers in stint charts | stints and pit stops of drivers classified DNS, or with no timed lap, are dropped; a caption names them | `data.stints`, `data.pit_stops`, `data.dns_drivers` |
| `time_lost_seconds` for neutralised stops | NULL in the dashboard queries (the warehouse keeps it for the pit-loss medians) | `data.pit_stops` |
| Retired-driver projection / lap-count message | a retired driver gets a sentence instead of the stale stint projection; the diagnostic counts this driver's timed laps | `insights.retirement_note`, `fit_diagnostics` |
| Degradation caption, extrapolated "fresh tyre pace" | one caption that says the slope is fuel-corrected; the age-0 pace is labelled and flagged when the clean laps start later (`is_fresh_pace_extrapolated`, `pace_at_first_observed_age_seconds`) | `workspaces/_common.py`, `fct_compound_pace_model`, `insights.pace_fit_table` |
| Slow stops in undercut contests | `any_slow_stop` on `fct_undercut_overcut` plus a hide checkbox | model, `data.undercuts`, analyst post-race |
| "Race lap" label | slider is "Replay lap (each car's own lap count)" with a help text about the leader's lap | `components/race_timeline.py` |
| "Unknown" compound | one label "Unknown (not reported)" on every chart; UNKNOWN / TEST_UNKNOWN are not fitted in the compound model | `charts/_common.py`, `fct_compound_pace_model` |
| Masked-share note on maps | caption with the share of masked distance bins under the circuit map | `insights.masked_note`, `components/telemetry.py` |
| Corner averages in qualifying | qualifying and practice use each driver's fastest complete lap; the basis is stated | `data.corners` |
| Finishing-position evaluation | scored on classified cars only, against a "finish = grid" benchmark; retirements compared as a count; base rate built from the same kind of session | `insights.evaluate_finishing`, `data.grid_finish_history` |
| Doc counts | README counts updated to the measured ones | `README.md` |

### Batch C follow-ups (real-data findings)

| Finding | Change |
|---|---|
| 2026 feed words the virtual safety car "VSC DEPLOYED" / "VSC ENDING" (Montreal 2026: three VSCs gave no period, so the field ran 27 s slower on "green-flag" laps) | `int_track_status_periods` also matches `VSC %` messages |
| 2026 feed sends "RED FLAG - RACE SUSPENDED" with no flag value (2023-2025: flag = RED) | RED periods are also recognised from the message |
| Red-flag stops (pit-lane times 1,200-2,500 s) in the pit-loss medians: a neutralised median of 1,900 s at one circuit | `is_red_flag_stop`, `is_implausible_pit_time` (var `max_plausible_pit_lane_seconds`, 180) on `fct_pit_stops`; the medians skip them and the circuit tables count them (`red_flag_stops`, `excluded_long_stops`); `assert_pit_lane_time_plausible` only warns for unexplained stops; new `assert_circuit_neutralised_loss_is_plausible` |

| Red flag period closed by the first `TRACK CLEAR` two minutes into the suspension (2026: 13:05 red flag, restart 13:33, period ended 13:08) | A RED period ends at the next `SESSION STARTED` (the restart) when there is one; otherwise at the next green/clear track flag as before |
| Lap-1/2 red flags (Monaco and Suzuka 2024) not tagged: a lap 1 often has no start time, so it never overlaps a period | `fct_pit_stops.is_red_flag_stop` is also TRUE when the pit entry falls inside a RED period (60 s slack); new test `assert_red_stops_are_flagged_by_time` |
| Red flags on lap 1 or before the start (Monaco, Suzuka 2024; Spa 2025) gave `fct_safety_car_events.start_lap` NULL once the red period ended at the restart | a period that starts before any lap has a start time gets `start_lap` 1 |
| Neutralised pit-stop cost of 47-79 s against 25-30 s green, and a negative discount ratio: `time_lost_seconds` compares the stop with the driver's own clean pace, but under an SC/VSC every car is 25-30 s slower on those laps | `fct_pit_stops.time_lost_vs_field_seconds` = (in-lap + out-lap) minus the median lap time of the OTHER cars' laps that started within 45 s (var `field_reference_window_seconds`) of the stopper's in-lap and of its out-lap, at least `min_field_cars_for_reference` (3) of each; matching on lap number compared a lapped car with a lap from another moment; the circuit and as-of neutralised medians use it; shown in the pit table; new tests `assert_time_lost_vs_field_is_consistent` and (warn-level) `assert_neutralisation_discount_is_positive` |

### Review of pull request #3 (8 findings)

| Finding | Change |
|---|---|
| Stints of a practice/qualifying driver with no timed lap hidden | the no-timed-lap test in `data.stints` / `data.pit_stops` applies to Race and Sprint only, as in `dns_drivers` |
| A restart could stretch an earlier cleared red flag over the gap to a later stoppage | a restart closes a red flag only when it comes before the NEXT red flag begins; otherwise the next green/clear track flag does |
| NULL `is_implausible_pit_time` | not reproducible: `fct_pit_stops` keeps only stops with a lane time and tests the column not_null; documented in the model |
| Discount ratio mixed baselines (field-relative neutralised / own-pace green) | new `median_green_time_lost_vs_field_seconds`; the ratio uses it (both models); `median_green_time_lost_seconds` is unchanged for its consumers |
| Periods ending before any lap start dropped | `fct_safety_car_events` LEFT JOINs the laps: such a period is a lap-1 event (start 1, end 1) |
| Red-flag stops found by pit-entry time could enter the green counts and medians | green = not under SC/VSC/red, not a red-flag stop, not implausibly long (both models) |
| Padded `' UNKNOWN '` compound | `compound_label` strips before comparing |
