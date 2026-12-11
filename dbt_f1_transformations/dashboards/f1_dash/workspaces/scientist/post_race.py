"""Race Data Scientist / Post-race: how good were the models, and could a different strategy have helped?"""
import streamlit as st
from ... import charts, data, insights
from ...components import plot, header, kpis, simulator
from ...provenance import panel
from .._common import need_context, need_race


def render(con):
    ctx = need_context(con)
    if ctx is None:
        return
    st.header("Race Data Scientist: Post-race")
    header.banner(ctx, "Race Data Scientist", "post")
    if not need_race(ctx, "Model evaluation"):
        return
    sk = ctx.session_key
    t1, t2, t3, t4 = st.tabs(["Finishing-position model", "Lap-time model", "Safety car", "Strategy counterfactual"])
    with t1:
        panel("Predicted vs actual finishing position", "predicted", source="grid base rate trained on earlier sessions of the same kind only (ML-05 baseline)",
              note="Scored on cars that were CLASSIFIED only: the base rate's expected finish is conditional on finishing, so a retirement has no 'finish' to compare it with. "
                   "Retirements are compared as a count instead. The benchmark is 'finish where you started'.")
        grid, res = data.starting_grid(con, sk), data.results(con, sk)
        hist = data.grid_finish_history(con, ctx.start_time, ctx.session_type)
        out = insights.evaluate_finishing(grid, res, hist, 1)
        ev = out["rows"]
        if ev.empty:
            st.info(f"No earlier {ctx.session_type}s with grid positions to train the baseline on, so there is nothing to evaluate yet (see Data coverage > Data health).")
        elif out["scored"].empty:
            st.info("No classified car in this session had a grid slot to score.")
        else:
            m, nv = out["model"], out["naive"]
            kpis.kpi_row([("MAE", f"{m['mae']:.2f}", f"places; finish = grid: {nv['mae']:.2f}"), ("RMSE", f"{m['rmse']:.2f}", f"places; finish = grid: {nv['rmse']:.2f}"),
                          ("Bias", f"{m['bias']:+.2f}", "actual - predicted"), ("Cars scored", str(m["n"]), f"{out['excluded']} not classified"),
                          ("Retirements", f"{out['dnf_actual']}", f"base rate expected {out['dnf_expected']:.1f}")])
            plot.show(charts.predicted_vs_actual_fig(out["scored"], "predicted", "actual", "Predicted finish", "Actual finish"), st)
            verdict = "no better than" if m["mae"] >= nv["mae"] else "closer than"
            st.caption(f"On this race the base rate is {verdict} simply predicting that every car finishes where it started (MAE {m['mae']:.2f} against {nv['mae']:.2f}). "
                       "Predictions use only sessions that started before this one, but one race of ~20 cars is not enough to call a model good or bad.")
    with t2:
        panel("Lap-time model residuals", "derived", source="fct_compound_pace_model vs fct_lap_performance",
              note="IN-SAMPLE: the dbt model is fitted on this same race, so errors here are optimistic. Use it to find where a straight line fails.")
        laps = data.lap_table(con, sk)
        model = data.compound_pace(con, [sk])
        resid = insights.pace_model_residuals(laps, model)
        if resid.empty:
            st.info("No fitted compound models for this session.")
        else:
            m = insights.error_metrics(resid.actual, resid.predicted)
            kpis.kpi_row([("MAE", f"{m['mae']:.3f} s", "in-sample"), ("RMSE", f"{m['rmse']:.3f} s", ""), ("Bias", f"{m['bias']:+.3f} s", "actual - predicted"), ("Laps", str(m["n"]), "representative")])
            plot.show(charts.residual_fig(resid), st)
            st.dataframe(resid.groupby("driver").residual.agg(mae=lambda s: s.abs().mean(), bias="mean", laps="count").round(4).reset_index(), width="stretch", hide_index=True)
    with t3:
        panel("Observed neutralisations vs the hazard model", "historical", source="fct_safety_car_events, fct_safety_car_hazard_asof",
              note="Calibrating a rare-event model needs many races. Here we only show what happened next to what the model would have said BEFORE this race.")
        st.dataframe(data.neutralisations(con, sk), width="stretch", hide_index=True)
        plot.show(charts.sc_hazard_fig(data.sc_hazard(con, ctx.circuit_key, as_of_session_key=sk)), st)
    with t4:
        simulator.render(con, sk, driver=ctx.driver, key="ds_post_sim",
                         warning="In-sample counterfactual: the simulator is calibrated on THIS race's own laps, so it shows what the model thinks of alternatives, not what would have happened.")
        header.not_available("Strategy regret against rivals, SHAP / feature importance, drift monitoring",
                            "No multivariate model is trained in this project yet (see the model registry on the Data coverage page).")
