"""Read-only data access for the dashboards. Every function takes an open DuckDB connection and returns a DataFrame."""
import os
import duckdb
import pandas as pd
from .charts._common import compound_label

DEFAULT_DB = os.environ.get("F1_DUCKDB_PATH", "f1_local_warehouse.duckdb")


CURRENT_DB = None      # path of the warehouse opened by connect(), shown in the sidebar


def connect(path: str = None):
    """Open the warehouse READ-ONLY. DuckDB allows one writer: if dbt is running you get a clear error, not a hang."""
    path = path or DEFAULT_DB
    if not os.path.exists(path):
        raise FileNotFoundError(f"Warehouse not found at {path}. Set F1_DUCKDB_PATH or build it with dbt first.")
    global CURRENT_DB
    CURRENT_DB = path
    try:
        return duckdb.connect(path, read_only=True)
    except duckdb.IOException as exc:
        raise RuntimeError("The warehouse is locked by another process (probably a dbt run). Retry when it finishes.") from exc


def q(con, sql: str, params=None) -> pd.DataFrame:
    """Run a query and return a DataFrame. Floats are rounded to 6 decimals: it removes display noise such as 1e-13 'time left on table'."""
    df = con.execute(sql, params or []).df()
    fcols = df.select_dtypes("float").columns
    df[fcols] = df[fcols].round(6)
    return df


def sessions(con, race_only: bool = False):
    where = "WHERE session_type IN ('Race', 'Sprint')" if race_only else ""
    return q(con, f"SELECT session_key, year, session_name, session_type, location, circuit_short_name, session_start_time "
                  f"FROM dim_sessions {where} ORDER BY session_start_time DESC")


def label(row) -> str:
    return f"{row.year} {row.location} | {row.session_name} ({row.session_key})"


def drivers(con, session_key: int):
    return q(con, "SELECT driver_number, driver_acronym, full_name, team_name, team_color_hex FROM dim_driver_session WHERE session_key = ? ORDER BY driver_number", [session_key])


def results(con, session_key: int):
    return q(con, """SELECT r.final_position AS pos, d.driver_acronym AS driver, d.team_name AS team, r.grid_position AS grid,
        r.positions_gained_or_lost AS gained, r.classification_status AS status, r.laps_completed AS laps,
        r.total_points AS points, r.q1_seconds, r.q2_seconds, r.q3_seconds
        FROM fct_race_results r LEFT JOIN dim_driver_session d USING (session_key, driver_number)
        WHERE r.session_key = ? ORDER BY r.final_position""", [session_key])


def race_trace(con, session_key: int):
    return q(con, """SELECT t.lap_number, d.driver_acronym AS driver, t.gap_to_leader_by_cumulative_time_seconds AS gap_s,
        t.position_by_cumulative_time AS position, t.tyre_compound, t.track_status
        FROM fct_race_trace t LEFT JOIN dim_driver_session d USING (session_key, driver_number)
        WHERE t.session_key = ? ORDER BY t.lap_number, t.position_by_cumulative_time""", [session_key])


def lap_pace(con, session_key: int):
    return q(con, """SELECT d.driver_acronym AS driver, l.lap_number, l.lap_time_seconds, l.fuel_corrected_lap_time_seconds,
        l.tyre_compound, l.tyre_age_this_lap, l.track_status, l.is_representative_lap
        FROM fct_lap_performance l LEFT JOIN dim_driver_session d USING (session_key, driver_number)
        WHERE l.session_key = ? AND l.lap_time_seconds IS NOT NULL""", [session_key])


# A driver who never set a lap time has nothing to show on a stint or pit chart. OpenF1 can still list a stint (or even a lap row with no time) for a car that
# did not start (real data, Shanghai 2026: NOR, PIA, BOR and ALB), so the filter is "classified DNS, or no timed lap at all", not either test alone.
_STARTED = """AND NOT EXISTS (SELECT 1 FROM fct_race_results r WHERE r.session_key = {a}.session_key AND r.driver_number = {a}.driver_number AND r.classification_status = 'DNS')
        AND (NOT EXISTS (SELECT 1 FROM dim_sessions ds WHERE ds.session_key = {a}.session_key AND ds.session_type IN ('Race', 'Sprint'))
             OR EXISTS (SELECT 1 FROM fct_lap_performance lp WHERE lp.session_key = {a}.session_key AND lp.driver_number = {a}.driver_number AND lp.lap_time_seconds IS NOT NULL))"""
# the no-timed-lap test applies to Race and Sprint only, exactly as in dns_drivers(): in practice and qualifying a driver with stints but no timed lap (out-laps and in-laps only)
# is a driver who ran, not one who did not start, and must stay on the stint chart.


def dns_drivers(con, session_key: int) -> list:
    """Acronyms of the drivers who did not start the session (classified DNS, or no timed lap at all). Race and Sprint only: in practice and
    qualifying a driver with no timed lap is just a driver who stayed in the garage."""
    df = q(con, """SELECT DISTINCT d.driver_acronym AS driver FROM dim_driver_session d JOIN dim_sessions s USING (session_key)
        WHERE d.session_key = ? AND s.session_type IN ('Race', 'Sprint')
          AND (EXISTS (SELECT 1 FROM fct_race_results r WHERE r.session_key = d.session_key AND r.driver_number = d.driver_number AND r.classification_status = 'DNS')
               OR NOT EXISTS (SELECT 1 FROM fct_lap_performance lp WHERE lp.session_key = d.session_key AND lp.driver_number = d.driver_number AND lp.lap_time_seconds IS NOT NULL))
        ORDER BY 1""", [session_key])
    return [str(v) for v in df["driver"].dropna()]


def stints(con, session_key: int, include_dns: bool = False):
    """One row per stint. Drivers who did not start are left out (`dns_drivers` names them) unless `include_dns`."""
    guard = "" if include_dns else _STARTED.format(a="s")
    return q(con, f"""SELECT d.driver_acronym AS driver, s.stint_number, s.tyre_compound, s.first_lap, s.last_lap,
        s.stint_length_laps, s.avg_representative_lap_seconds, s.degradation_seconds_per_lap
        FROM fct_stints s LEFT JOIN dim_driver_session d USING (session_key, driver_number)
        WHERE s.session_key = ? {guard} ORDER BY d.driver_acronym, s.stint_number""", [session_key])


def pit_stops(con, session_key: int, include_dns: bool = False):
    """One row per pit stop. `time_lost_seconds` (against the driver's own clean pace) is NULL for a stop under SC/VSC/red: the in- and out-laps are slow for everybody there, so
    the figure is not the cost of the stop. `time_lost_vs_field_seconds` is: it compares the stop with the cars that stayed out on the same laps, so it is filled for neutralised
    stops too (NULL on lap 1 or when too few cars stayed out). Drivers who did not start are left out."""
    guard = "" if include_dns else _STARTED.format(a="p")
    red = "p.is_red_flag_stop" if column_exists(con, "fct_pit_stops", "is_red_flag_stop") else "FALSE AS is_red_flag_stop"
    vsf = "p.time_lost_vs_field_seconds" if column_exists(con, "fct_pit_stops", "time_lost_vs_field_seconds") else "CAST(NULL AS DOUBLE) AS time_lost_vs_field_seconds"
    long_ = "p.is_implausible_pit_time" if column_exists(con, "fct_pit_stops", "is_implausible_pit_time") else "(p.pit_lane_time_seconds > 180) AS is_implausible_pit_time"
    return q(con, f"""SELECT d.driver_acronym AS driver, p.stop_number, p.lap_number, p.compound_before, p.compound_after,
        p.pit_lane_time_seconds, p.stationary_time_seconds,
        CASE WHEN COALESCE(p.is_under_neutralisation, FALSE) THEN NULL ELSE p.time_lost_seconds END AS time_lost_seconds,
        {vsf},
        p.net_positions_gained, p.is_under_neutralisation, p.is_slow_stop, {red}, {long_}
        FROM fct_pit_stops p LEFT JOIN dim_driver_session d USING (session_key, driver_number)
        WHERE p.session_key = ? {guard} ORDER BY p.lap_number, d.driver_acronym""", [session_key])


def undercuts(con, session_key: int):
    """Undercut / overcut pairs. `any_slow_stop` (a slow stop in either car) is new: a warehouse built before it reports FALSE for every row."""
    slow = "u.any_slow_stop" if column_exists(con, "fct_undercut_overcut", "any_slow_stop") else "FALSE AS any_slow_stop"
    return q(con, f"""SELECT a.driver_acronym AS attacker, dd.driver_acronym AS defender, u.strategy_type, u.attacker_stop_lap,
        u.defender_stop_lap, u.gap_before_seconds, u.gap_after_seconds, u.gap_swing_seconds, u.attacker_ahead_after, u.any_neutralisation, {slow}
        FROM fct_undercut_overcut u
        LEFT JOIN dim_driver_session a ON a.session_key = u.session_key AND a.driver_number = u.attacker_driver_number
        LEFT JOIN dim_driver_session dd ON dd.session_key = u.session_key AND dd.driver_number = u.defender_driver_number
        WHERE u.session_key = ? ORDER BY u.attacker_stop_lap""", [session_key])


def points_progression(con, year: int):
    return q(con, """SELECT d.driver_acronym AS driver, p.session_start_time, p.cumulative_points, p.championship_position_after_session AS position
        FROM fct_points_progression p LEFT JOIN dim_driver_session d USING (session_key, driver_number)
        WHERE p.year = ? ORDER BY p.session_start_time""", [year])


def delta_trace(con, session_key: int):
    return q(con, """SELECT d.driver_acronym AS driver, t.distance_m, t.time_delta_seconds, t.speed_delta_kph
        FROM fct_lap_time_delta_trace t LEFT JOIN dim_driver_session d USING (session_key, driver_number)
        WHERE t.session_key = ? ORDER BY t.driver_number, t.distance_m""", [session_key])


def corners(con, session_key: int):
    """Per driver per detected corner. In a Race or Sprint it averages the driver's representative, complete laps. In Qualifying and practice it uses
    each driver's FASTEST complete lap instead: those sessions mix push laps with cool-down, out- and in-laps (the representative flag cannot tell them
    apart there, see int_lap_context), and an average over all of them says nothing about how the driver took the corner on a push lap.
    `laps_used` is the number of laps behind each value and `corner_basis` says which basis was used."""
    sk = int(session_key)                      # an integer, so it can sit in the SQL text safely (the query uses it three times)
    kind = q(con, "SELECT session_type FROM dim_sessions WHERE session_key = ?", [sk])
    if (not kind.empty) and kind.iloc[0, 0] in ("Race", "Sprint"):
        basis = "average of representative laps"
        used = f"SELECT DISTINCT driver_number, lap_number FROM fct_corner_performance WHERE session_key = {sk} AND is_representative_lap AND is_complete_lap"
    else:
        basis = "fastest lap"
        used = f"""SELECT cp.driver_number, cp.lap_number
            FROM (SELECT DISTINCT driver_number, lap_number FROM fct_corner_performance WHERE session_key = {sk} AND is_complete_lap) cp
            JOIN fct_lap_performance lp ON lp.session_key = {sk} AND lp.driver_number = cp.driver_number AND lp.lap_number = cp.lap_number
            WHERE lp.lap_time_seconds IS NOT NULL
            QUALIFY ROW_NUMBER() OVER (PARTITION BY cp.driver_number ORDER BY lp.lap_time_seconds) = 1"""
    return q(con, f"""WITH used AS ({used})
        SELECT c.corner_number, c.apex_distance_m, c.reference_apex_speed_kph, c.turn_angle_deg, c.turn_direction, c.speed_class,
        d.driver_acronym AS driver, ROUND(AVG(p.apex_speed_kph), 1) AS avg_apex_kph, ROUND(AVG(p.entry_speed_kph), 1) AS avg_entry_kph,
        ROUND(AVG(p.brake_to_apex_distance_m), 0) AS avg_brake_to_apex_m, COUNT(DISTINCT p.lap_number) AS laps_used, '{basis}' AS corner_basis
        FROM dim_session_corners c
        LEFT JOIN (SELECT p0.* FROM fct_corner_performance p0 JOIN used u ON u.driver_number = p0.driver_number AND u.lap_number = p0.lap_number
                   WHERE p0.session_key = {sk}) p ON p.session_key = c.session_key AND p.corner_number = c.corner_number
        LEFT JOIN dim_driver_session d ON d.session_key = p.session_key AND d.driver_number = p.driver_number
        WHERE c.session_key = {sk} GROUP BY ALL ORDER BY c.corner_number, d.driver_acronym""")


def column_exists(con, table: str, column: str) -> bool:
    """True when the table or view has the column (a warehouse built before a new column was added does not)."""
    n = con.execute("SELECT COUNT(*) FROM information_schema.columns WHERE table_name = ? AND column_name = ?", [table, column]).fetchone()[0]
    return n > 0


def has_tables(con, *names: str) -> bool:
    """True when every named table/view exists in the warehouse (the as-of marts are new: an older warehouse does not have them yet)."""
    n = con.execute(f"SELECT COUNT(DISTINCT table_name) FROM information_schema.tables WHERE table_name IN ({', '.join('?' * len(names))})", list(names)).fetchone()[0]
    return n == len(names)


def sc_hazard(con, circuit_key: int = None, as_of_session_key: int = None):
    """Safety-car start probability by laps remaining. With `as_of_session_key` (the session being analysed) it is LEAKAGE-SAFE: built only from
    races that started before that session (fct_safety_car_hazard_asof). Without it, or on a warehouse that has not built that mart yet, it is
    the all-races view (fct_safety_car_hazard), which includes the analysed race and later ones: use that only to explore the model itself."""
    if as_of_session_key is not None and has_tables(con, "fct_safety_car_hazard_asof"):
        return q(con, "SELECT circuit_key, track_status, laps_remaining, p_at_least_one_start, races_observed, low_sample "
                      "FROM fct_safety_car_hazard_asof WHERE as_of_session_key = ? ORDER BY track_status, laps_remaining", [as_of_session_key])
    where = "WHERE circuit_key = ?" if circuit_key is not None else ""
    return q(con, f"SELECT circuit_key, track_status, laps_remaining, p_at_least_one_start, races_observed, low_sample "
                  f"FROM fct_safety_car_hazard {where} ORDER BY circuit_key, track_status, laps_remaining",
             [circuit_key] if circuit_key is not None else None)


def radio_coverage(con, session_key: int):
    """(clips, transcribed) for a session: team-radio clips OpenF1 lists for it (fct_team_radio) and how many have a USABLE transcript in
    fct_radio_messages. That table keeps a row for every clip, including failed downloads and clips with no recognised speech (about 4% and 5% in
    the real data), so only non-empty transcripts count. Tells 'OpenF1 has no radio for this session' from 'there is radio but no usable transcript'."""
    clips = con.execute("SELECT COUNT(*) FROM fct_team_radio WHERE session_key = ?", [session_key]).fetchone()[0]
    done = con.execute("SELECT COUNT(*) FROM fct_radio_messages WHERE session_key = ? AND transcript IS NOT NULL AND TRIM(transcript) <> ''", [session_key]).fetchone()[0]
    # a transcript implies a clip: if the clip mart lags the transcripts (it is built from a different raw file), never report "5 of 1"
    return max(int(clips), int(done)), int(done)


def radio(con, session_key: int):
    return q(con, """SELECT radio_timestamp, driver_number, driver_name, lap_number, tyre_compound, track_status, transcript,
        mentions_pit_call, mentions_tyres, mentions_neutralisation, mentions_drs, mentions_penalty, mentions_power_unit
        FROM fct_radio_messages WHERE session_key = ? ORDER BY radio_timestamp""", [session_key])


# ---------------------------------------------------------------------------------------------------------------------
# Context and session navigation (season -> Grand Prix -> session)
# ---------------------------------------------------------------------------------------------------------------------
def meetings(con):
    return q(con, """SELECT year, meeting_key, MAX(meeting_name) AS meeting_name, MAX(location) AS location, MAX(circuit_key) AS circuit_key,
        MIN(session_start_time) AS first_session FROM dim_sessions GROUP BY year, meeting_key ORDER BY first_session DESC""")


def meeting_sessions(con, meeting_key: int):
    return q(con, "SELECT session_key, session_name, session_type, session_start_time, year, circuit_key, location FROM dim_sessions "
                  "WHERE meeting_key = ? ORDER BY session_start_time", [meeting_key])


def session_row(con, session_key: int):
    df = q(con, "SELECT session_key, meeting_key, year, circuit_key, circuit_short_name, location, session_name, session_type, session_start_time "
                "FROM dim_sessions WHERE session_key = ?", [session_key])
    return None if df.empty else df.iloc[0]


def session_laps(con, session_key: int) -> int:
    df = q(con, "SELECT MAX(lap_number) AS n FROM fct_lap_performance WHERE session_key = ?", [session_key])
    return int(df.iloc[0, 0]) if not df.empty and pd.notna(df.iloc[0, 0]) else 0       # a session with no laps gives NA, not 0


def session_has(con, table: str, session_key: int) -> bool:
    return int(q(con, f"SELECT COUNT(*) FROM {table} WHERE session_key = ?", [session_key]).iloc[0, 0]) > 0


# ---------------------------------------------------------------------------------------------------------------------
# Pre-race: ONLY information that existed before the race started (no leakage)
# ---------------------------------------------------------------------------------------------------------------------
def prior_sessions(con, meeting_key: int, before_ts):
    """Sessions of the same Grand Prix weekend that started before the target race."""
    return q(con, "SELECT session_key, session_name, session_type, session_start_time FROM dim_sessions "
                  "WHERE meeting_key = ? AND session_start_time < ? ORDER BY session_start_time", [meeting_key, before_ts])


def prior_races_at_circuit(con, circuit_key: int, before_ts):
    return q(con, """SELECT s.year, s.session_key, s.session_name, s.session_start_time, d.driver_acronym AS winner, d.team_name AS winning_team
        FROM dim_sessions s
        JOIN fct_race_results r ON r.session_key = s.session_key AND r.final_position = 1
        LEFT JOIN dim_driver_session d ON d.session_key = r.session_key AND d.driver_number = r.driver_number
        WHERE s.circuit_key = ? AND s.session_type IN ('Race', 'Sprint') AND s.session_start_time < ? ORDER BY s.session_start_time DESC""",
             [circuit_key, before_ts])


def qualifying_results(con, session_keys):
    if not len(session_keys):
        return pd.DataFrame()
    ph = ",".join("?" * len(session_keys))
    return q(con, f"""SELECT s.session_name, r.final_position AS pos, d.driver_acronym AS driver, d.team_name AS team,
        r.q1_seconds, r.q2_seconds, r.q3_seconds
        FROM fct_race_results r JOIN dim_sessions s USING (session_key)
        LEFT JOIN dim_driver_session d USING (session_key, driver_number)
        WHERE r.session_key IN ({ph}) AND s.session_type = 'Qualifying' ORDER BY s.session_start_time, r.final_position""", list(session_keys))


def grid_finish_history(con, before_ts, session_type: str = "Race"):
    """(grid, finish) pairs of completed sessions of the SAME KIND (Race or Sprint) BEFORE the target: the base rate for finishing-position probabilities.
    A Sprint is 19 laps with its own scoring and rarely sees a retirement or a pit stop, so a Sprint is not scored against a base rate built from Races."""
    return q(con, """SELECT r.session_key, r.grid_position, r.final_position, r.classification_status
        FROM fct_race_results r JOIN dim_sessions s USING (session_key)
        WHERE s.session_type = ? AND s.session_start_time < ? AND r.grid_position IS NOT NULL""", [session_type, before_ts])


def starting_grid(con, session_key: int):
    return q(con, """SELECT r.grid_position AS grid, d.driver_acronym AS driver, d.team_name AS team, r.driver_number
        FROM fct_race_results r LEFT JOIN dim_driver_session d USING (session_key, driver_number)
        WHERE r.session_key = ? AND r.grid_position IS NOT NULL ORDER BY r.grid_position""", [session_key])


def compound_pace(con, session_keys):
    """Fitted pace per driver per compound. `is_fresh_pace_extrapolated` / `pace_at_first_observed_age_seconds` are new columns: a warehouse built before them
    gets them derived here (extrapolated when the first clean lap is older than 3 laps). Compounds OpenF1 does not name are never returned."""
    if not len(session_keys):
        return pd.DataFrame()
    ph = ",".join("?" * len(session_keys))
    has_new = column_exists(con, "fct_compound_pace_model", "is_fresh_pace_extrapolated")
    extra = ("c.is_fresh_pace_extrapolated, c.pace_at_first_observed_age_seconds" if has_new else
             "(c.min_tyre_age > 3) AS is_fresh_pace_extrapolated, c.fresh_tyre_pace_seconds + c.degradation_seconds_per_lap * c.min_tyre_age AS pace_at_first_observed_age_seconds")
    return q(con, f"""SELECT c.session_key, s.session_name, d.driver_acronym AS driver, c.tyre_compound, c.clean_laps, c.fresh_tyre_pace_seconds,
        c.degradation_seconds_per_lap, c.r_squared, c.min_tyre_age, c.max_tyre_age, {extra}
        FROM fct_compound_pace_model c JOIN dim_sessions s USING (session_key)
        LEFT JOIN dim_driver_session d USING (session_key, driver_number)
        WHERE c.session_key IN ({ph}) AND c.tyre_compound NOT IN ('UNKNOWN', 'TEST_UNKNOWN') ORDER BY s.session_start_time, d.driver_acronym, c.tyre_compound""", list(session_keys))


def weather_by_lap(con, session_keys):
    if not len(session_keys):
        return pd.DataFrame()
    ph = ",".join("?" * len(session_keys))
    return q(con, f"""SELECT s.session_name, w.session_key, w.lap_number, AVG(w.air_temperature) AS air_temp, AVG(w.track_temperature) AS track_temp,
        AVG(w.humidity) AS humidity, AVG(w.wind_speed) AS wind_speed, MAX(CASE WHEN w.is_raining_at_lap_start THEN 1 ELSE 0 END) AS raining
        FROM fct_weather_impact w JOIN dim_sessions s USING (session_key)
        WHERE w.session_key IN ({ph}) GROUP BY ALL ORDER BY s.session_name, w.lap_number""", list(session_keys))


def standings_before(con, session_key: int):
    return q(con, """SELECT d.driver_acronym AS driver, d.team_name AS team, c.season_starting_position AS season_start_pos,
        c.current_championship_position AS pos, c.total_points AS points
        FROM fct_championship_standings c LEFT JOIN dim_driver_session d USING (session_key, driver_number)
        WHERE c.session_key = ? ORDER BY c.current_championship_position""", [session_key])


def constructor_standings(con, session_key: int):
    return q(con, "SELECT team_name AS team, current_championship_position AS pos, total_points AS points "
                  "FROM fct_constructor_standings WHERE session_key = ? ORDER BY current_championship_position", [session_key])


# ---------------------------------------------------------------------------------------------------------------------
# Timing, telemetry and events (used by all three roles)
# ---------------------------------------------------------------------------------------------------------------------
def lap_table(con, session_key: int):
    """One row per driver per lap with timing, gaps, tyre and track state (the analyst's central table). `is_restart_lap` is FALSE everywhere on a
    warehouse built before that flag existed."""
    restart = "l.is_restart_lap" if column_exists(con, "fct_lap_performance", "is_restart_lap") else "FALSE AS is_restart_lap"
    return q(con, f"""SELECT d.driver_acronym AS driver, d.team_name AS team, l.driver_number, l.lap_number, l.lap_time_seconds,
        l.duration_sector_1 AS s1, l.duration_sector_2 AS s2, l.duration_sector_3 AS s3, l.speed_trap_st,
        l.tyre_compound, l.tyre_age_this_lap, l.stint_number, l.track_status, l.is_in_lap, l.is_out_lap, {restart}, l.is_representative_lap,
        l.fuel_corrected_lap_time_seconds, l.delta_to_driver_median_seconds, l.delta_to_session_best_representative_seconds,
        l.position_end, l.gap_to_leader_end_seconds, l.gap_to_car_ahead_end_seconds, l.lap_start_ts
        FROM fct_lap_performance l LEFT JOIN dim_driver_session d USING (session_key, driver_number)
        WHERE l.session_key = ? ORDER BY l.lap_number, l.position_end""", [session_key])


def telemetry_lap_summary(con, session_key: int):
    return q(con, """SELECT d.driver_acronym AS driver, t.driver_number, t.lap_number, t.top_speed_kph, t.min_speed_kph, t.avg_speed_kph,
        t.full_throttle_fraction, t.braking_fraction, t.braking_zone_count, t.drs_open_fraction, t.max_gear,
        l.is_in_lap, l.is_out_lap, l.is_representative_lap
        FROM fct_telemetry_lap_summary t LEFT JOIN dim_driver_session d USING (session_key, driver_number)
        LEFT JOIN fct_lap_performance l ON l.session_key = t.session_key AND l.driver_number = t.driver_number AND l.lap_number = t.lap_number
        WHERE t.session_key = ? ORDER BY t.lap_number, d.driver_acronym""", [session_key])


def fastest_laps(con, session_key: int):
    return q(con, """SELECT d.driver_acronym AS driver, f.driver_number, f.lap_number, f.fastest_lap_time_seconds, f.tyre_compound,
        f.speed_trap_st, f.theoretical_best_lap_seconds, f.time_left_on_table_seconds, f.session_rank, f.gap_to_session_fastest_seconds
        FROM fct_fastest_laps f LEFT JOIN dim_driver_session d USING (session_key, driver_number)
        WHERE f.session_key = ? ORDER BY f.session_rank""", [session_key])


def distance_trace(con, session_key: int, driver_number: int, lap_number: int):
    return q(con, """SELECT distance_m, avg_speed_kph AS speed_kph, avg_throttle AS throttle, max_brake AS brake, gear, x, y, elapsed_seconds, is_complete_lap
        FROM fct_telemetry_distance_trace WHERE session_key = ? AND driver_number = ? AND lap_number = ? ORDER BY distance_bin""",
             [session_key, driver_number, lap_number])


def overtakes(con, session_key: int, include_first_lap: bool = True):
    """Overtakes of a session. Lap 1 is the start shuffle: the feed records every swap of the first corners (on the real data one car passed the same rival
    and was passed back within the lap, all landing in the same position), so pages hide it by default and say so."""
    return q(con, """SELECT o.lap_number, a.driver_acronym AS overtaker, b.driver_acronym AS overtaken, o.post_overtake_position AS new_pos,
        o.was_in_drs_range_before_pass AS drs_range_proxy, o.is_probable_pit_cycle_pass AS pit_cycle, o.overtaker_tyre_compound, o.tyre_age_delta
        FROM fct_overtakes o
        LEFT JOIN dim_driver_session a ON a.session_key = o.session_key AND a.driver_number = o.overtaking_driver_number
        LEFT JOIN dim_driver_session b ON b.session_key = o.session_key AND b.driver_number = o.overtaken_driver_number
        WHERE o.session_key = ? AND (? OR o.lap_number > 1) ORDER BY o.lap_number""", [session_key, bool(include_first_lap)])


def penalties(con, session_key: int):
    return q(con, """SELECT p.lap_number, p.driver_number, d.driver_acronym AS driver, p.penalty_type, p.penalty_seconds, p.reason, p.served_lap
        FROM fct_penalties p LEFT JOIN dim_driver_session d USING (session_key, driver_number)
        WHERE p.session_key = ? ORDER BY p.lap_number""", [session_key])


def neutralisations(con, session_key: int):
    return q(con, "SELECT track_status, start_lap, end_lap, duration_laps FROM fct_safety_car_events WHERE session_key = ? ORDER BY start_lap", [session_key])


def lap_incidents(con, session_key: int):
    return q(con, """SELECT i.lap_number, d.driver_acronym AS driver, i.neutralisation_status, i.primary_flag, i.incident_categories,
        i.race_control_message_count AS messages
        FROM fct_lap_incidents i LEFT JOIN dim_driver_session d USING (session_key, driver_number)
        WHERE i.session_key = ? AND i.is_affected_by_incident ORDER BY i.lap_number, d.driver_acronym""", [session_key])


def positions_by_lap(con, session_key: int):
    return q(con, """SELECT t.lap_number, d.driver_acronym AS driver, t.position_by_cumulative_time AS position
        FROM fct_race_trace t LEFT JOIN dim_driver_session d USING (session_key, driver_number)
        WHERE t.session_key = ? ORDER BY t.lap_number, t.position_by_cumulative_time""", [session_key])


def pit_loss(con, circuit_key: int, as_of_session_key: int = None):
    """Typical pit stop cost at a circuit. With `as_of_session_key` it uses only stops from sessions before that one (fct_pit_loss_asof; no row when
    there is no earlier stop at the circuit). Without it, or on a warehouse that has not built that mart, it is the all-stops view."""
    if as_of_session_key is not None and has_tables(con, "fct_pit_loss_asof"):
        return q(con, "SELECT * FROM fct_pit_loss_asof WHERE as_of_session_key = ?", [as_of_session_key])
    return q(con, "SELECT * FROM fct_pit_loss_by_circuit WHERE circuit_key = ?", [circuit_key])


def data_coverage(con):
    """Row counts of the marts the dashboard reads, to show what the warehouse does and does not contain."""
    tables = ["dim_sessions", "dim_driver_session", "fct_lap_performance", "fct_telemetry_lap_summary", "fct_telemetry_distance_trace",
              "fct_race_results", "fct_race_trace", "fct_stints", "fct_pit_stops", "fct_overtakes", "fct_penalties", "fct_weather_impact",
              "fct_safety_car_events", "fct_compound_pace_model", "fct_radio_messages", "dim_session_corners"]
    rows = []
    for t in tables:
        try:
            rows.append({"table": t, "rows": int(q(con, f"SELECT COUNT(*) FROM {t}").iloc[0, 0])})
        except Exception:
            rows.append({"table": t, "rows": None})
    return pd.DataFrame(rows)


def points_before(con, year: int, before_ts):
    """Championship points per driver computed from results of sessions that started BEFORE `before_ts` (leakage-safe standings)."""
    return q(con, """SELECT d.driver_acronym AS driver, d.team_name AS team, p.cumulative_points AS points, p.championship_position_after_session AS pos
        FROM fct_points_progression p LEFT JOIN dim_driver_session d USING (session_key, driver_number)
        WHERE p.year = ? AND p.session_start_time < ?
        QUALIFY ROW_NUMBER() OVER (PARTITION BY p.driver_number ORDER BY p.session_start_time DESC) = 1
        ORDER BY pos""", [year, before_ts])


def sc_events_at_circuit(con, circuit_key: int, before_ts):
    return q(con, """SELECT e.year, e.track_status, e.start_lap, e.end_lap, e.duration_laps FROM fct_safety_car_events e JOIN dim_sessions s USING (session_key)
        WHERE e.circuit_key = ? AND s.session_start_time < ? ORDER BY s.session_start_time DESC, e.start_lap""", [circuit_key, before_ts])


def race_order(con, session_key: int):
    """Position and gaps from CUMULATIVE race time: internally consistent (no duplicate positions), unlike the position feed sampled at lap end."""
    return q(con, """SELECT t.lap_number, t.driver_number, t.position_by_cumulative_time AS position,
        t.gap_to_leader_by_cumulative_time_seconds AS gap_to_leader,
        t.gap_to_leader_by_cumulative_time_seconds - LAG(t.gap_to_leader_by_cumulative_time_seconds) OVER (PARTITION BY t.lap_number ORDER BY t.position_by_cumulative_time) AS interval
        FROM fct_race_trace t WHERE t.session_key = ? ORDER BY t.lap_number, t.position_by_cumulative_time""", [session_key])


def is_fixture_warehouse(con) -> bool:
    """True for the synthetic CI warehouse (built by `make ci-test`): by file name, or by holding only the fixture session keys 9001-9003."""
    name = (CURRENT_DB or "").replace("\\", "/").lower()
    if "ci.duckdb" in name or ".ci_raw" in name:
        return True
    keys = set(q(con, "SELECT session_key FROM dim_sessions")["session_key"])
    return bool(keys) and keys <= {9001, 9002, 9003, 9004}


def incident_summary(con, session_key: int):
    """One row per lap and kind of incident (not one per driver per lap): a yellow flag over the whole field is one event."""
    return q(con, """SELECT lap_number, neutralisation_status, primary_flag, incident_categories,
        MAX(race_control_message_count) AS messages, COUNT(*) AS cars_affected
        FROM fct_lap_incidents WHERE session_key = ? AND is_affected_by_incident
        GROUP BY lap_number, neutralisation_status, primary_flag, incident_categories ORDER BY lap_number, primary_flag""", [session_key])


def health_checks(con):
    """Data-health table: things that were wrong on real data and that a pipeline run should keep visible."""
    def one(sql):
        try:
            v = q(con, sql).iloc[0, 0]
            return None if pd.isna(v) else v          # an empty aggregate (for example no VSC at all) is None, not pd.NA
        except Exception:
            return None
    rows = []
    races = one("SELECT COUNT(DISTINCT session_key) FROM fct_race_results WHERE session_type IN ('Race','Sprint')")
    with_grid = one("SELECT COUNT(*) FROM (SELECT session_key FROM fct_race_results WHERE session_type IN ('Race','Sprint') GROUP BY 1 HAVING COUNT(grid_position) > 0) t")
    rows.append(("Races/sprints with starting-grid positions", f"{with_grid} of {races}", None if races is None else ("ok" if with_grid == races else "warn"),
                 "Without them: no positions gained/lost and no grid-vs-finish baseline. Check the starting_grid extract and its session_key."))
    tel = one("SELECT COUNT(DISTINCT t.session_key) FROM fct_telemetry_lap_summary t JOIN dim_sessions s USING (session_key) WHERE s.session_type IN ('Race','Sprint')")
    rows.append(("Races/sprints with telemetry", f"{tel} of {races}", "ok" if tel and tel == races else "info",
                 "Telemetry is large and loaded per session; build more with telemetry_only_sessions."))
    vsc = one("SELECT MAX(duration_laps) FROM fct_safety_car_events WHERE track_status = 'VSC'")
    sc = one("SELECT MAX(duration_laps) FROM fct_safety_car_events WHERE track_status = 'SC'")
    rows.append(("Longest VSC / SC period (laps)", f"{vsc} / {sc}", None if vsc is None and sc is None else ("warn" if (vsc or 0) > 12 or (sc or 0) > 20 else "ok"),
                 "A VSC far longer than ~12 laps means a closing message was missed and nothing superseded it; unclosed periods are capped."))
    pit = one("SELECT ROUND(MEDIAN(pit_lane_time_seconds), 1) FROM fct_pit_stops")
    rows.append(("Median pit-lane time, race stops (s)", str(pit), None if pit is None else ("ok" if 15 <= pit <= 40 else "warn"),
                 "Practice/qualifying garage visits are excluded; a value outside 15-40 s points at a units or data problem."))
    nulls = one("""SELECT ROUND(100.0 * AVG(CASE WHEN l.lap_time_seconds IS NULL THEN 1 ELSE 0 END), 1) FROM fct_lap_performance l
                   JOIN dim_sessions s USING (session_key) WHERE s.session_type IN ('Race','Sprint')""")
    rows.append(("Race laps without a lap time (%)", str(nulls), None if nulls is None else ("ok" if nulls < 5 else "warn"),
                 "Mostly retiring cars' last laps. Cumulative race time falls back to lap-start differences."))
    return pd.DataFrame(rows, columns=["check", "result", "status", "why it matters"])


def drivers_with_laps(con, session_key: int):
    """Driver numbers that have at least one lap row in the session (a DNS driver has none)."""
    return set(q(con, "SELECT DISTINCT driver_number FROM fct_lap_performance WHERE session_key = ?", [session_key])["driver_number"])


def race_events(con, session_key: int):
    """One table of everything that happened, by lap: neutralisations, penalties, pit stops, retirements and the fastest lap."""
    parts = []
    nz = neutralisations(con, session_key)
    if not nz.empty:
        parts.append(pd.DataFrame({"lap": nz["start_lap"], "end_lap": nz["end_lap"], "kind": "Neutralisation", "driver": None,
                                   "detail": nz["track_status"] + " for " + nz["duration_laps"].astype(str) + " laps (" + nz["start_lap"].astype(str) + "-" + nz["end_lap"].astype(str) + ")"}))
    pn = penalties(con, session_key)
    if not pn.empty:
        parts.append(pd.DataFrame({"lap": pn["lap_number"], "kind": "Penalty", "driver": pn["driver"],
                                   "detail": pn["penalty_type"].astype(str) + " " + pn["penalty_seconds"].astype(str) + "s: " + pn["reason"].astype(str)
                                             + pn["served_lap"].map(lambda v: "" if pd.isna(v) else f" (served lap {int(v)})")}))
    ps = pit_stops(con, session_key)
    if not ps.empty:
        under = ps["is_under_neutralisation"].fillna(False).map({True: " (under neutralisation)", False: ""})
        parts.append(pd.DataFrame({"lap": ps["lap_number"], "kind": "Pit stop", "driver": ps["driver"],
                                   "detail": ps["compound_before"].map(compound_label) + " > " + ps["compound_after"].map(compound_label) + ", pit lane " + ps["pit_lane_time_seconds"].round(1).astype(str) + "s" + under}))
    rs = results(con, session_key)
    if not rs.empty:
        dnf = rs[rs["status"].isin(["DNF", "DSQ"]) & (rs["laps"] > 0)]
        if not dnf.empty:
            parts.append(pd.DataFrame({"lap": dnf["laps"] + 1, "kind": "Retirement", "driver": dnf["driver"], "detail": dnf["status"] + " after " + dnf["laps"].astype(str) + " laps"}))
    fl = fastest_laps(con, session_key)
    if not fl.empty:
        top = fl.iloc[0]
        parts.append(pd.DataFrame({"lap": [top["lap_number"]], "kind": "Fastest lap", "driver": [top["driver"]], "detail": [f"{top['fastest_lap_time_seconds']:.3f}s"]}))
    if not parts:
        return pd.DataFrame(columns=["lap", "end_lap", "kind", "driver", "detail"])
    ev = pd.concat(parts, ignore_index=True).dropna(subset=["lap"])
    ev["lap"] = ev["lap"].astype(int)
    return ev.sort_values(["lap", "kind"]).reset_index(drop=True)


def penalties_so_far(pn: pd.DataFrame, lap: int) -> pd.DataFrame:
    """Penalties issued up to `lap` for a replay. A penalty's `served_lap` is only shown once that lap has been reached: before, it is future information."""
    d = pn[pn["lap_number"] <= lap].copy()
    if "served_lap" in d:
        d["served_lap"] = d["served_lap"].where(d["served_lap"].isna() | (d["served_lap"] <= lap)).astype("Int64")
    return d


def sessions_with_telemetry(con):
    """Session keys that have per-lap telemetry built (telemetry is large and is built per session with telemetry_only_sessions)."""
    return set(q(con, "SELECT DISTINCT session_key FROM fct_telemetry_lap_summary")["session_key"])


def race_distance(con, session_key: int) -> int:
    """Race distance in laps = laps completed by the classified leader. NOT MAX(lap_number) of the lap table: that also counts rows recorded after the
    flag (cool-down laps), which made a 56-lap race look like 58. Falls back to the lap table when there is no classification."""
    df = q(con, "SELECT MAX(laps_completed) FROM fct_race_results WHERE session_key = ? AND classification_status IN ('Finished', 'Lapped')", [session_key])
    if not df.empty and pd.notna(df.iloc[0, 0]) and int(df.iloc[0, 0]) > 0:
        return int(df.iloc[0, 0])
    return session_laps(con, session_key)
