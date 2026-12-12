"""Race Analyst / Post-race: where was time won and lost, and what was decisive."""
import streamlit as st
from ... import charts, data
from ...components import plot, header, kpis
from ...provenance import panel
from .._common import DEGRADATION_NOTE, dns_caption, need_context, need_race


def render(con):
    ctx = need_context(con)
    if ctx is None:
        return
    st.header("Race Analyst: Post-race")
    header.banner(ctx, "Race Analyst", "post")
    if not need_race(ctx, "The post-race review"):
        return
    sk = ctx.session_key
    res = data.results(con, sk)
    fl = data.fastest_laps(con, sk)
    if not res.empty:
        win = res.iloc[0]
        best = res.loc[res["gained"].idxmax()] if res["gained"].notna().any() else None
        kpis.kpi_row([("Winner", win.driver, win.team), ("Fastest lap", f"{fl.iloc[0].driver} {kpis.fmt_lap(fl.iloc[0].fastest_lap_time_seconds)}" if not fl.empty else "-", "session best"),
                      ("Biggest mover", f"{best.driver} {int(best.gained):+d}" if best is not None else "n/a", "grid to finish" if best is not None else "no grid data"), ("Classified", str(int((res.status.isin(['Finished', 'Lapped'])).sum())), f"of {len(res)}")])
    panel("Classification", "measured", source="fct_race_results")
    if res["grid"].isna().all():
        st.warning("Grid positions are missing for this race, so 'grid' and 'gained' are empty (see Data coverage > Data health).")
    st.dataframe(res.drop(columns=[c for c in ("q1_seconds", "q2_seconds", "q3_seconds") if res[c].isna().all()]), width="stretch", hide_index=True)
    st.download_button("Export classification (CSV)", res.to_csv(index=False), file_name=f"classification_{sk}.csv", mime="text/csv")

    t1, t2, t3, t4 = st.tabs(["Positions and pace", "Tyres and strategy", "Overtaking and events", "Championship"])
    laps = data.lap_table(con, sk)
    with t1:
        panel("Position progression", "derived", source="fct_race_trace")
        plot.show(charts.position_progression_fig(data.positions_by_lap(con, sk), highlight=[ctx.acronym(ctx.driver)]), st)
        panel("Race trace", "derived", note="Gap to the leader by cumulative lap time.")
        plot.show(charts.race_trace_fig(data.race_trace(con, sk)), st)
        panel("Lap times", "measured", source="fct_lap_performance",
              note="Representative laps exclude first, in, out, yellow, SC/VSC, red laps and slow outliers. Fuel correction is assumption-driven.")
        only_rep = st.checkbox("Representative laps only", value=True, key="ana_post_rep")
        fuel = st.checkbox("Fuel-corrected", value=True, key="ana_post_fuel")
        plot.show(charts.lap_scatter_fig(data.lap_pace(con, sk), only_rep, fuel), st)
        panel("Sector performance", "derived")
        plot.show(charts.sector_heatmap_fig(laps), st)
        panel("Fastest and theoretical best laps", "derived", source="fct_fastest_laps")
        st.dataframe(fl, width="stretch", hide_index=True)
    with t2:
        stints, ps = data.stints(con, sk), data.pit_stops(con, sk)
        panel("Tyre strategy", "measured", source="fct_stints, fct_pit_stops")
        plot.show(charts.stint_gantt_fig(stints, ps), st)
        dns_caption(con, sk)
        panel("Degradation per stint", "estimated", source="fct_stints", note=DEGRADATION_NOTE)
        plot.show(charts.degradation_fig(stints), st)
        panel("Pit stops", "measured", note="Pit-lane time is not stationary time (stationary_time_seconds is the time in the box where OpenF1 reports it). time_lost_seconds is only meaningful for green-flag stops, so it is left empty for a stop under a safety car, VSC or red flag (is_under_neutralisation): the in/out laps are slow for everyone there. time_lost_vs_field_seconds is the cost against the cars that stayed out on the same two laps, so it also works under a safety car or VSC.")
        plot.show(charts.pit_duration_fig(ps), st)
        if "is_implausible_pit_time" in ps and ps["is_implausible_pit_time"].fillna(False).astype(bool).any():
            n_long = int(ps["is_implausible_pit_time"].fillna(False).astype(bool).sum())
            st.caption(f"{n_long} stop{'s' if n_long != 1 else ''} longer than 3 minutes (the race was red-flagged, or a car sat in the pit lane) {'are' if n_long != 1 else 'is'} not drawn: "
                       "they stay in the table below and are left out of every pit-loss median.")
        st.dataframe(ps, width="stretch", hide_index=True)
        panel("Undercut / overcut contests", "estimated", source="fct_undercut_overcut")
        uc = data.undercuts(con, sk)
        if not uc.empty and "any_neutralisation" in uc:
            hide_sc = st.checkbox("Hide contests that involve a stop under a safety car or VSC", value=True, key="ana_post_uc_sc",
                                  help="Under a neutralisation everybody stops together, so gap swings there say nothing about undercut or overcut strategy.")
            if hide_sc:
                uc = uc[~uc["any_neutralisation"].fillna(False).astype(bool)]
        if not uc.empty and "any_slow_stop" in uc:
            hide_slow = st.checkbox("Hide contests in which either car made a slow stop", value=True, key="ana_post_uc_slow",
                                    help="A stop that is several seconds slower than the session's median decides the contest by itself: the gap swing then measures the pit crew, not the strategy.")
            if hide_slow:
                uc = uc[~uc["any_slow_stop"].fillna(False).astype(bool)]
        st.dataframe(uc, width="stretch", hide_index=True) if not uc.empty else st.caption("No related pit-stop pairs with the attacker directly behind the defender (after the filters above).")
    with t3:
        panel("Race events", "measured", note="Neutralisations, penalties, pit stops, retirements and the fastest lap on one lap axis.")
        ev = data.race_events(con, sk)
        plot.show(charts.event_timeline_fig(ev), st)
        st.dataframe(ev, width="stretch", hide_index=True)
        panel("Overtakes", "estimated", source="fct_overtakes", note="'drs_range_proxy' is a gap heuristic, not actual DRS activation.")
        lap1 = st.checkbox("Include lap 1 (the start shuffle: positions swap repeatedly)", value=False, key="ana_post_ov1")
        st.dataframe(data.overtakes(con, sk, include_first_lap=lap1), width="stretch", hide_index=True)
        panel("Neutralisations, penalties and incidents", "measured")
        st.dataframe(data.neutralisations(con, sk), width="stretch", hide_index=True)
        st.dataframe(data.penalties(con, sk), width="stretch", hide_index=True)
        st.dataframe(data.incident_summary(con, sk), width="stretch", hide_index=True)
    with t4:
        panel(f"{ctx.year} points progression", "derived", source="fct_points_progression", note="Computed from results with the season-aware scoring seed.")
        prog = data.points_progression(con, ctx.year)
        if not st.checkbox("Show the rest of the season", value=False, key="ana_post_season"):
            prog = prog[prog["session_start_time"] <= ctx.start_time]
        plot.show(charts.points_fig(prog), st)
        st.dataframe(data.constructor_standings(con, sk), width="stretch", hide_index=True)
