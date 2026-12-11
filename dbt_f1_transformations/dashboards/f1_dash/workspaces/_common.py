import streamlit as st
from .. import state
from ..components import plot


def need_context(con):
    plot.reset()
    ctx = state.current(con)
    if ctx is None:
        st.info("No sessions in the warehouse yet. Run the pipeline and `dbt build` first.")
    return ctx


def need_laps(total_laps: int, session_name: str) -> bool:
    """A session can exist in dim_sessions with no lap rows (extract missing, or a session that was never run)."""
    if total_laps < 1:
        st.warning(f"No lap data for {session_name} in the warehouse, so the replay and lap-based panels are empty. Check the extract for this session (Data coverage).")
        return False
    return True


def need_race(ctx, what: str) -> bool:
    if not ctx.is_race:
        st.info(f"{what} needs a Race or Sprint session. Pick one in the sidebar (current: {ctx.session_name}).")
        return False
    return True


# One wording for every "degradation per stint" panel. The slope is of the FUEL-CORRECTED lap time (races and sprints), so the old caption that said it
# "includes fuel" was wrong; what is left in it is everything the fixed correction does not remove.
DEGRADATION_NOTE = ("Regression slope of the fuel-corrected lap time on tyre age, over clean laps (green-flag, not in/out/restart). Fuel burn is already removed with a "
                    "fixed assumption (var fuel_effect_seconds_per_lap, 0.035 s/lap by default; practice and qualifying are not corrected), so the slope still includes track "
                    "evolution, traffic and any error in that assumption: it is not tyre wear alone. A negative value means the car got faster over the stint "
                    "(track evolution, or fuel burn the fixed correction under-counts, outweighed wear).")


def dns_caption(con, session_key: int):
    """A caption naming the drivers left out of the stint and pit charts because they did not start."""
    from .. import data
    names = data.dns_drivers(con, session_key)
    if names:
        st.caption(f"Not shown: {', '.join(names)} did not start (no timed lap), so there is no stint or pit stop to draw for them.")
