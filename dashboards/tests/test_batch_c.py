"""Batch C of the data review: restart laps, lap-based rolling average, DNS drivers, neutralised time lost, retirement messages, degradation and
'fresh tyre pace' wording, slow stops in undercut contests, the replay-lap label, unnamed compounds, masked share, qualifying corner basis and the
finishing-position evaluation. The query functions run on tiny in-memory DuckDB tables (the CI fixtures have no DNS driver or qualifying corner data);
the page-level checks use the fixture warehouse."""
import pathlib

import duckdb
import numpy as np
import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest
from f1_dash import charts, data, insights
from f1_dash.charts._common import UNKNOWN_COMPOUND_LABEL, compound_label

RACE, RACE_MEETING = 9002, 1001


@pytest.fixture
def con(warehouse_path):
    c = data.connect(warehouse_path)
    yield c
    c.close()


def _page_with(module, db, patch="", session=RACE, meeting=RACE_MEETING, state=""):
    def script(module, db, session, meeting, patch, state):
        import importlib
        import pandas as pd
        import streamlit as st
        from f1_dash import data
        st.session_state["ctx_meeting"], st.session_state["ctx_session"] = meeting, session
        ns = {"data": data, "pd": pd, "st": st}
        exec(state, ns)
        exec(patch, ns)
        importlib.import_module(f"f1_dash.workspaces.{module}").render(data.connect(db))
    return AppTest.from_function(script, args=(module, db, session, meeting, patch, state), default_timeout=90).run()


# ---------------------------------------------------------------------------------------------------------------------------------------------------
# In-memory warehouse for the query functions
# ---------------------------------------------------------------------------------------------------------------------------------------------------
def mem(with_slow_flag: bool = True):
    c = duckdb.connect(":memory:")
    c.execute("CREATE TABLE dim_sessions AS SELECT * FROM (VALUES (1, 'Race'), (2, 'Qualifying')) t(session_key, session_type)")
    c.execute("""CREATE TABLE dim_driver_session AS SELECT * FROM (VALUES (1, 1, 'VER'), (1, 2, 'NOR'), (1, 3, 'PIA'), (2, 1, 'VER'), (2, 2, 'NOR')) t(session_key, driver_number, driver_acronym)""")
    c.execute("""CREATE TABLE fct_race_results AS SELECT * FROM (VALUES (1, 1, 'Finished'), (1, 2, 'DNS'), (1, 3, 'DNF')) t(session_key, driver_number, classification_status)""")
    # driver 2 did not start (classified DNS) but OpenF1 still has a stint and a lap row without a time; driver 3 is not classified DNS but never set a time
    c.execute("""CREATE TABLE fct_lap_performance AS SELECT * FROM (VALUES
        (1, 1, 1, 95.0), (1, 1, 2, 94.0), (1, 2, 1, NULL), (1, 3, 1, NULL),
        (2, 1, 1, 120.0), (2, 1, 2, 90.0), (2, 1, 3, 85.0), (2, 2, 1, 91.0)) t(session_key, driver_number, lap_number, lap_time_seconds)""")
    c.execute("""CREATE TABLE fct_stints AS SELECT * FROM (VALUES (1, 1, 1, 'MEDIUM', 1, 20, 20, 95.0, 0.05), (1, 2, 1, 'HARD', 1, 20, 20, NULL, NULL), (1, 3, 1, 'UNKNOWN', 1, 3, 3, NULL, NULL))
        t(session_key, driver_number, stint_number, tyre_compound, first_lap, last_lap, stint_length_laps, avg_representative_lap_seconds, degradation_seconds_per_lap)""")
    c.execute("""CREATE TABLE fct_pit_stops AS SELECT * FROM (VALUES
        (1, 1, 1, 10, 'MEDIUM', 'HARD', 22.4, 2.6, 21.0, 3, FALSE, FALSE), (1, 1, 2, 30, 'HARD', 'MEDIUM', 22.0, 2.4, 12.5, 1, TRUE, FALSE), (1, 2, 1, 5, 'HARD', 'MEDIUM', 25.0, NULL, 40.0, 0, FALSE, TRUE))
        t(session_key, driver_number, stop_number, lap_number, compound_before, compound_after, pit_lane_time_seconds, stationary_time_seconds, time_lost_seconds, net_positions_gained, is_under_neutralisation, is_slow_stop)""")
    undercut_cols = "session_key, attacker_driver_number, defender_driver_number, strategy_type, attacker_stop_lap, defender_stop_lap, gap_before_seconds, gap_after_seconds, gap_swing_seconds, attacker_ahead_after, any_neutralisation"
    if with_slow_flag:
        c.execute(f"CREATE TABLE fct_undercut_overcut AS SELECT * FROM (VALUES (1, 1, 2, 'UNDERCUT', 10, 11, 1.0, -2.0, 3.0, TRUE, FALSE, TRUE)) t({undercut_cols}, any_slow_stop)")
    else:
        c.execute(f"CREATE TABLE fct_undercut_overcut AS SELECT * FROM (VALUES (1, 1, 2, 'UNDERCUT', 10, 11, 1.0, -2.0, 3.0, TRUE, FALSE)) t({undercut_cols})")
    # corners: a Race (representative laps 5 and 6 at 100 / 110, lap 7 is not representative) and a Qualifying session
    c.execute("""CREATE TABLE dim_session_corners AS SELECT * FROM (VALUES (1, 1, 500.0, 120.0, 90.0, 'RIGHT', 'medium'), (2, 1, 500.0, 120.0, 90.0, 'RIGHT', 'medium'))
        t(session_key, corner_number, apex_distance_m, reference_apex_speed_kph, turn_angle_deg, turn_direction, speed_class)""")
    c.execute("""CREATE TABLE fct_corner_performance AS SELECT * FROM (VALUES
        (1, 1, 5, 1, 100.0, 150.0, 40.0, TRUE, TRUE), (1, 1, 6, 1, 110.0, 160.0, 42.0, TRUE, TRUE), (1, 1, 7, 1, 60.0, 90.0, 20.0, FALSE, TRUE),
        (2, 1, 1, 1, 50.0, 80.0, 10.0, FALSE, TRUE),  (2, 1, 2, 1, 120.0, 170.0, 45.0, FALSE, TRUE), (2, 1, 3, 1, 118.0, 168.0, 44.0, FALSE, TRUE),
        (2, 1, 4, 1, 140.0, 190.0, 50.0, FALSE, FALSE))
        t(session_key, driver_number, lap_number, corner_number, apex_speed_kph, entry_speed_kph, brake_to_apex_distance_m, is_representative_lap, is_complete_lap)""")
    return c


def test_drivers_who_did_not_start_are_left_out_of_stint_and_pit_data():
    c = mem()
    assert list(data.stints(c, 1)["driver"]) == ["VER"] and list(data.pit_stops(c, 1)["driver"].unique()) == ["VER"]
    assert data.dns_drivers(c, 1) == ["NOR", "PIA"]                                  # classified DNS, and no timed lap at all
    assert set(data.stints(c, 1, include_dns=True)["driver"]) == {"VER", "NOR", "PIA"}
    assert data.dns_drivers(c, 2) == []                                              # qualifying: a driver in the garage is not a DNS


def test_time_lost_is_hidden_for_a_stop_under_a_neutralisation_but_kept_for_green_stops():
    ps = data.pit_stops(mem(), 1).set_index("stop_number")
    assert ps.loc[1, "time_lost_seconds"] == 21.0
    assert pd.isna(ps.loc[2, "time_lost_seconds"]) and bool(ps.loc[2, "is_under_neutralisation"])
    assert "time_lost_vs_field_seconds" in ps and ps["time_lost_vs_field_seconds"].isna().all()           # an older warehouse has no such column: empty, not an error


def test_fixture_stops_under_the_safety_car_have_no_time_lost_in_the_dashboard(con):
    ps = data.pit_stops(con, 9003)
    under = ps[ps["is_under_neutralisation"].fillna(False).astype(bool)]
    assert not under.empty and under["time_lost_seconds"].isna().all()
    assert con.execute("SELECT COUNT(*) FROM fct_pit_stops WHERE session_key = 9003 AND is_under_neutralisation AND time_lost_seconds IS NOT NULL").fetchone()[0] > 0   # the warehouse keeps it


def test_undercuts_carry_the_slow_stop_flag_and_an_old_warehouse_reports_false():
    assert bool(data.undercuts(mem(True), 1)["any_slow_stop"].iloc[0]) is True
    assert bool(data.undercuts(mem(False), 1)["any_slow_stop"].iloc[0]) is False


def test_undercut_marts_flag_slow_stops_on_the_fixtures(con):
    u = data.undercuts(con, RACE)
    assert "any_slow_stop" in u and u["any_slow_stop"].dtype == bool


def test_race_corners_average_the_representative_laps_only():
    c = data.corners(mem(), 1)
    assert c.iloc[0]["avg_apex_kph"] == 105.0 and c.iloc[0]["laps_used"] == 2 and c.iloc[0]["corner_basis"] == "average of representative laps"


def test_qualifying_corners_use_each_drivers_fastest_complete_lap_not_an_average():
    c = data.corners(mem(), 2)
    row = c[c["driver"] == "VER"].iloc[0]
    # lap 3 is the fastest timed lap (85 s) and is complete; lap 4 would be faster but is incomplete telemetry. Averaging every lap would give ~96.
    assert row["avg_apex_kph"] == 118.0
    assert row["laps_used"] == 1 and row["corner_basis"] == "fastest lap"


def test_corners_on_the_fixture_race_still_have_every_corner(con):
    c = data.corners(con, RACE)
    assert c.corner_number.nunique() == 3 and set(c["corner_basis"]) == {"average of representative laps"}
    q = data.corners(con, 9001)
    assert set(q["corner_basis"]) <= {"fastest lap"}


# ---------------------------------------------------------------------------------------------------------------------------------------------------
# Restart laps
# ---------------------------------------------------------------------------------------------------------------------------------------------------
def _laps():
    return pd.DataFrame({"driver_number": 1, "lap_number": [2, 3, 4, 5], "lap_time_seconds": [90.0, 94.0, 93.5, 90.0], "delta_to_driver_median_seconds": [0.0, 4.0, 3.5, 0.0],
                         "is_in_lap": False, "is_out_lap": False, "track_status": "GREEN", "is_restart_lap": [False, True, True, False],
                         "fuel_corrected_lap_time_seconds": [90.0, 94.0, 93.5, 90.0]})


def test_restart_laps_do_not_raise_a_slow_green_lap_alert_but_a_normal_lap_still_does():
    alerts = insights.engineering_alerts(_laps(), pd.DataFrame(), pd.DataFrame(), 1, 5)
    assert alerts == []                                                              # laps 3 and 4 are slow restart laps: the cars are bunched and cold
    slow = _laps().assign(is_restart_lap=False)
    assert [a[1] for a in insights.engineering_alerts(slow, pd.DataFrame(), pd.DataFrame(), 1, 5)] == [3, 4]
    assert insights.engineering_alerts(_laps().drop(columns="is_restart_lap"), pd.DataFrame(), pd.DataFrame(), 1, 5)       # a frame without the flag behaves as before


def test_the_anomaly_screen_skips_restart_laps():
    laps = pd.DataFrame({"driver_number": 1, "lap_number": range(1, 21), "lap_time_seconds": [90.0 + 0.01 * i for i in range(20)], "is_in_lap": False, "is_out_lap": False})
    laps.loc[9, "lap_time_seconds"] = 99.0
    laps["fuel_corrected_lap_time_seconds"] = laps["lap_time_seconds"]
    assert insights.robust_anomalies(laps.assign(is_restart_lap=False))["is_anomaly"].any()
    kept = insights.robust_anomalies(laps.assign(is_restart_lap=laps["lap_number"] == 10))
    assert 10 not in set(kept["lap_number"]) and not kept["is_anomaly"].any()


def test_restart_laps_are_never_representative_in_the_warehouse(con):
    laps = data.lap_table(con, RACE)
    assert "is_restart_lap" in laps and laps["is_restart_lap"].any()
    assert not laps.loc[laps["is_restart_lap"], "is_representative_lap"].any()
    assert (laps.loc[laps["is_restart_lap"], "track_status"] == "GREEN").all()       # a restart lap keeps its GREEN status: it is only kept out of the clean laps


# ---------------------------------------------------------------------------------------------------------------------------------------------------
# Rolling average, compounds, fits, messages
# ---------------------------------------------------------------------------------------------------------------------------------------------------
def test_the_rolling_average_is_lap_based_so_it_does_not_reach_across_a_stop():
    laps = pd.DataFrame({"driver": "ANT", "lap_number": [8, 9, 14, 15], "lap_time_seconds": [97.0, 97.2, 99.0, 99.4], "is_representative_lap": True})
    fig = charts.pace_rolling_fig(laps, ["ANT"], window=3)
    line = next(t for t in fig.data if t.mode == "lines")
    ys = list(line.y)
    assert ys[0] == 97.0 and ys[1] == pytest.approx(97.1)                            # lap 9: laps 8 and 9
    assert all(np.isnan(v) for v in ys[2:6])                                         # laps 10 to 13: no clean lap, nothing drawn
    assert ys[6] == 99.0                                                             # lap 14 is NOT averaged with laps 8 and 9 from before the stop (a row-based window gave 97.7)
    assert ys[7] == pytest.approx(99.2)


def test_an_unnamed_compound_has_one_honest_label_on_every_chart():
    assert compound_label("UNKNOWN") == compound_label("TEST_UNKNOWN") == compound_label(None) == compound_label(float("nan")) == UNKNOWN_COMPOUND_LABEL
    assert compound_label("SOFT") == "SOFT"
    st_ = pd.DataFrame({"driver": ["A", "B", "C"], "stint_number": 1, "tyre_compound": ["UNKNOWN", None, "HARD"], "first_lap": 1, "last_lap": 20, "degradation_seconds_per_lap": 0.05})
    names = [t.name for t in charts.stint_gantt_fig(st_).data]
    assert names.count(UNKNOWN_COMPOUND_LABEL) == 1 and "UNKNOWN" not in names and "None" not in names
    assert UNKNOWN_COMPOUND_LABEL in {t.name for t in charts.degradation_fig(st_).data}
    laps = pd.DataFrame({"driver": "A", "lap_number": [1, 2], "tyre_compound": ["UNKNOWN", "HARD"], "is_representative_lap": True, "lap_time_seconds": [90.0, 91.0], "fuel_corrected_lap_time_seconds": [90.0, 91.0]})
    assert UNKNOWN_COMPOUND_LABEL in {t.name for t in charts.lap_scatter_fig(laps).data}


def test_pit_stop_events_do_not_print_none_for_a_missing_compound(con):
    ps = pd.DataFrame({"compound_before": [None, "HARD"], "compound_after": ["UNKNOWN", "MEDIUM"]})
    assert (ps["compound_before"].map(compound_label) + " > " + ps["compound_after"].map(compound_label)).tolist() == [f"{UNKNOWN_COMPOUND_LABEL} > {UNKNOWN_COMPOUND_LABEL}", f"HARD > MEDIUM"]


def test_usable_fits_never_include_an_unnamed_compound():
    df = pd.DataFrame({"session_name": "Race", "driver": "A", "tyre_compound": ["MEDIUM", "UNKNOWN", "TEST_UNKNOWN"], "clean_laps": 12, "fresh_tyre_pace_seconds": 90.0,
                       "degradation_seconds_per_lap": 0.05, "r_squared": 0.5})
    assert list(insights.usable_pace_fits(df)) == [True, False, False]


def test_the_pace_table_says_the_age_0_pace_is_extrapolated_when_it_is():
    cp = pd.DataFrame({"session_name": "Race", "driver": ["A", "B"], "tyre_compound": "HARD", "clean_laps": 12, "min_tyre_age": [1.0, 9.0], "max_tyre_age": [20.0, 25.0],
                       "fresh_tyre_pace_seconds": [90.0, 88.0], "pace_at_first_observed_age_seconds": [90.05, 88.45], "degradation_seconds_per_lap": [0.05, 0.05], "r_squared": 0.5,
                       "is_fresh_pace_extrapolated": [False, True]})
    t = insights.pace_fit_table(cp)
    assert "fresh_tyre_pace_seconds" not in t and list(t["age_0_is_extrapolated"]) == ["within data", "extrapolated"]
    assert list(t["pace_at_age_0_s"]) == [90.0, 88.0] and list(t["pace_at_first_observed_age_s"]) == [90.05, 88.45]


def test_compound_pace_reports_the_extrapolation_flag_for_old_and_new_warehouses(con):
    cp = data.compound_pace(con, [RACE])
    assert {"is_fresh_pace_extrapolated", "pace_at_first_observed_age_seconds"} <= set(cp.columns) and cp["is_fresh_pace_extrapolated"].dtype == bool
    old = mem()
    old.execute("CREATE TABLE fct_compound_pace_model AS SELECT 1 AS session_key, 1 AS driver_number, 'HARD' AS tyre_compound, 10 AS clean_laps, 88.0 AS fresh_tyre_pace_seconds, "
                "0.05 AS degradation_seconds_per_lap, 0.5 AS r_squared, 9.0 AS min_tyre_age, 25.0 AS max_tyre_age")
    old.execute("ALTER TABLE dim_sessions ADD COLUMN session_name VARCHAR; ALTER TABLE dim_sessions ADD COLUMN session_start_time TIMESTAMP")
    got = data.compound_pace(old, [1])
    assert bool(got["is_fresh_pace_extrapolated"].iloc[0]) and got["pace_at_first_observed_age_seconds"].iloc[0] == pytest.approx(88.45)


def test_fit_diagnostics_counts_this_drivers_timed_laps_and_names_the_untimed_one():
    laps = pd.DataFrame({"driver_number": [44] * 5 + [1] * 4000, "lap_number": list(range(1, 6)) + [i % 50 + 1 for i in range(4000)],
                         "lap_time_seconds": [90.0, 90.1, 90.2, 90.3, None] + [90.0] * 4000, "stint_number": [1] * 5 + [1] * 4000, "tyre_compound": "HARD",
                         "tyre_age_this_lap": list(range(1, 6)) + [1] * 4000, "is_representative_lap": [True, True, False, False, False] + [True] * 4000})
    msg = insights.fit_diagnostics(laps, 44, 20)
    assert "4 timed laps" in msg and "1 with no lap time" in msg and "4005" not in msg          # never the whole field's row count


def test_a_retired_driver_gets_a_sentence_instead_of_a_stale_projection():
    res = pd.DataFrame({"driver": ["VER", "ALO", "NOR"], "status": ["Finished", "DNF", "DNS"], "laps": [57, 44, 0]})
    assert insights.retirement_note(res, "VER", 50) is None
    assert insights.retirement_note(res, "ALO", 44) is None                          # still on its last completed lap
    msg = insights.retirement_note(res, "ALO", 46)
    assert "retired on lap 45" in msg and "44 completed laps" in msg and "no running stint" in msg
    assert "did not start" in insights.retirement_note(res, "NOR", 10)
    assert insights.retirement_note(res, "XXX", 10) is None and insights.retirement_note(pd.DataFrame(), "ALO", 46) is None


def test_the_scientist_replay_does_not_project_a_retired_cars_old_stint(warehouse_path):
    # fixture sprint 9003: driver 44 retires after lap 8
    at = _page_with("scientist.during_race", warehouse_path, session=9003, meeting=1002, state="st.session_state['ctx_driver'] = 44; st.session_state['ds_dur_lap'] = 11")
    assert not at.exception, [str(e.value) for e in at.exception]
    assert any("retired on lap 9" in i.value for i in at.info)
    early = _page_with("scientist.during_race", warehouse_path, session=9003, meeting=1002, state="st.session_state['ctx_driver'] = 44; st.session_state['ds_dur_lap'] = 6")
    assert not any("retired on lap" in i.value for i in early.info)


# ---------------------------------------------------------------------------------------------------------------------------------------------------
# Masked share, evaluation, labels, captions
# ---------------------------------------------------------------------------------------------------------------------------------------------------
def test_masked_share_note_says_how_much_of_the_lap_is_masked():
    tr = pd.DataFrame({"distance_m": range(0, 100, 10), "speed_kph": [200.0] * 8 + [None, None]})
    m = insights.masked_share(tr)
    assert m == {"bins": 10, "masked": 2, "share": 0.2}
    note = insights.masked_note(tr, "VER's fastest lap")
    assert "20%" in note and "2 of 10" in note and "VER's fastest lap" in note and "treat the corner speeds" in note
    assert insights.masked_note(tr.assign(speed_kph=200.0)) is None and insights.masked_note(pd.DataFrame()) is None
    assert "under 1%" in insights.masked_note(pd.DataFrame({"speed_kph": [1.0] * 200 + [None]}))


def test_evaluation_scores_classified_cars_only_and_counts_retirements_separately():
    hist = pd.DataFrame([{"session_key": k, "grid_position": g, "final_position": g, "classification_status": "Finished"} for k in (1, 2, 3, 4) for g in (1, 2, 3, 4)])
    hist.loc[(hist.session_key == 1) & (hist.grid_position == 3), ["final_position", "classification_status"]] = [18, "DNF"]
    grid = pd.DataFrame({"grid": [1, 2, 3, 4], "driver": ["A", "B", "C", "D"], "team": "x", "driver_number": [1, 2, 3, 4]})
    res = pd.DataFrame({"pos": [1, 2, 3, 19], "driver": ["B", "A", "D", "C"], "status": ["Finished", "Finished", "Finished", "DNF"], "laps": [57, 57, 57, 20]})
    out = insights.evaluate_finishing(grid, res, hist, window=0)
    assert set(out["scored"]["driver"]) == {"A", "B", "D"} and out["excluded"] == 1       # C retired: it has no finish to compare with the classified-only expectation
    assert out["dnf_actual"] == 1 and out["dnf_expected"] == pytest.approx(0.25)           # the base rate gave grid 3 a 1-in-4 DNF chance
    assert out["naive"]["mae"] == pytest.approx((1 + 1 + 1) / 3) and out["model"]["n"] == 3
    old_style = insights.error_metrics([2, 1, 19, 3], [out["rows"].set_index("driver").loc[d, "predicted"] for d in "ABCD"][:4])
    assert old_style["mae"] > out["model"]["mae"]                                          # scoring the retirement as a P19 finish is what inflated the error
    assert insights.evaluate_finishing(grid, res, hist.head(0))["rows"].empty and insights.evaluate_finishing(grid, res, hist.head(0))["scored"].empty


def test_finishing_history_is_built_from_sessions_of_the_same_kind(con):
    ts = pd.Timestamp("2030-01-01", tz="UTC")
    races = data.grid_finish_history(con, ts, "Race")
    sprints = data.grid_finish_history(con, ts, "Sprint")
    kinds = dict(con.execute("SELECT session_key, session_type FROM dim_sessions").fetchall())
    assert set(kinds[k] for k in races.session_key) <= {"Race"} and set(kinds[k] for k in sprints.session_key) <= {"Sprint"}
    assert len(data.grid_finish_history(con, ts)) == len(races)                             # the default stays the Race base rate


def test_the_replay_slider_says_it_is_each_cars_own_lap_count(warehouse_path):
    at = _page_with("analyst.during_race", warehouse_path)
    sl = at.slider(key="ana_dur_lap")
    assert sl.label == "Replay lap (each car's own lap count)" and "Race lap" not in sl.label


def test_degradation_panels_no_longer_claim_the_slope_includes_fuel(warehouse_path):
    from f1_dash.workspaces._common import DEGRADATION_NOTE
    assert "includes fuel" not in DEGRADATION_NOTE and "fuel-corrected" in DEGRADATION_NOTE and "0.035" in DEGRADATION_NOTE
    for module in ("engineer.post_race", "analyst.post_race"):
        at = _page_with(module, warehouse_path)
        assert not at.exception, [str(e.value) for e in at.exception]
        text = " ".join(m.value for m in at.markdown)
        assert "fuel-corrected" in text and "includes fuel" not in text


def test_the_pit_panel_says_time_lost_is_empty_under_a_neutralisation(warehouse_path):
    at = _page_with("analyst.post_race", warehouse_path, session=9003, meeting=1002)
    assert not at.exception, [str(e.value) for e in at.exception]
    assert "left empty for a stop under a safety car" in " ".join(m.value for m in at.markdown)


def test_the_undercut_table_can_hide_contests_with_a_slow_stop(warehouse_path):
    at = _page_with("analyst.post_race", warehouse_path)
    assert not at.exception, [str(e.value) for e in at.exception]
    labels = [c.label for c in at.checkbox]
    assert any("slow stop" in l for l in labels)


def test_the_engineer_pages_say_what_the_corner_numbers_are_averages_of(warehouse_path):
    at = _page_with("engineer.post_race", warehouse_path)
    assert not at.exception, [str(e.value) for e in at.exception]
    assert any("average over their representative" in c.value for c in at.caption)
    q = _page_with("engineer.pre_race", warehouse_path, session=9002, meeting=1001)
    assert not q.exception, [str(e.value) for e in q.exception]


def test_long_red_flag_stops_are_flagged_and_left_out_of_the_pit_duration_chart():
    c = mem()
    c.execute("ALTER TABLE fct_pit_stops ALTER pit_lane_time_seconds TYPE DOUBLE")                 # the VALUES literals made it DECIMAL(3,1)
    c.execute("ALTER TABLE fct_pit_stops ADD COLUMN is_red_flag_stop BOOLEAN; ALTER TABLE fct_pit_stops ADD COLUMN is_implausible_pit_time BOOLEAN")
    c.execute("UPDATE fct_pit_stops SET is_red_flag_stop = FALSE, is_implausible_pit_time = FALSE; "
              "UPDATE fct_pit_stops SET pit_lane_time_seconds = 1572.5, is_red_flag_stop = TRUE, is_implausible_pit_time = TRUE WHERE stop_number = 2")
    ps = data.pit_stops(c, 1)
    assert ps["is_implausible_pit_time"].sum() == 1 and ps["is_red_flag_stop"].sum() == 1
    fig = charts.pit_duration_fig(ps)
    assert max(max(t.y) for t in fig.data if len(t.y)) < 100                         # the 1,572 s stop does not flatten the chart
    old = data.pit_stops(mem(), 1)                                                    # a warehouse without the columns: derived from the lane time
    assert list(old["is_implausible_pit_time"]) == [False, False] and not old["is_red_flag_stop"].any()


def test_stop_time_lost_against_the_field_is_available_for_a_neutralised_stop():
    c = mem()
    c.execute("ALTER TABLE fct_pit_stops ADD COLUMN time_lost_vs_field_seconds DOUBLE")
    c.execute("UPDATE fct_pit_stops SET time_lost_vs_field_seconds = 11.0 WHERE stop_number = 2")      # the VSC stop of the in-memory table: 12.5 s against its own pace, 11 s against the field
    ps = data.pit_stops(c, 1).set_index("stop_number")
    assert pd.isna(ps.loc[2, "time_lost_seconds"]) and ps.loc[2, "time_lost_vs_field_seconds"] == 11.0


def test_a_practice_or_qualifying_driver_with_stints_but_no_timed_lap_stays_on_the_stint_chart():
    c = mem()
    c.execute("INSERT INTO dim_driver_session VALUES (2, 3, 'PIA')")
    c.execute("INSERT INTO fct_stints VALUES (2, 3, 1, 'SOFT', 1, 3, 3, NULL, NULL)")        # qualifying: out-laps and in-laps only, no timed lap
    assert "PIA" in set(data.stints(c, 2)["driver"]) and data.dns_drivers(c, 2) == []         # not DNS (dns_drivers agrees), so not hidden
    assert "PIA" not in set(data.stints(c, 1)["driver"])                                       # in a Race the same driver IS left out: no timed lap at all


def test_a_padded_unknown_compound_gets_the_unknown_label():
    for raw in (" UNKNOWN ", "TEST_UNKNOWN ", "\tunknown", "  ", " nan "):
        assert compound_label(raw) == UNKNOWN_COMPOUND_LABEL
    assert compound_label(" SOFT ") == "SOFT"
    st_ = pd.DataFrame({"driver": ["A", "B"], "stint_number": 1, "tyre_compound": [" UNKNOWN ", "TEST_UNKNOWN "], "first_lap": 1, "last_lap": 10, "degradation_seconds_per_lap": 0.0})
    assert [t.name for t in charts.stint_gantt_fig(st_).data] == [UNKNOWN_COMPOUND_LABEL]
