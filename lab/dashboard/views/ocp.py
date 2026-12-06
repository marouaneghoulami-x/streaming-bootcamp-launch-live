import streamlit as st

from common import REFRESH, alert_table, batch_vs_stream, fmt, header, kpis, line, live, metric, why_and_inject, windows

K = "ocp"
header(K)
why_and_inject(K)


@st.fragment(run_every=REFRESH)
def live_view():
    k = kpis(K)
    c = st.columns(4)
    metric(c[0], "Assets monitored", fmt(k.get("assets")))
    metric(c[1], "Assets at risk now", fmt(k.get("assets_at_risk")))
    metric(c[2], "Warnings raised", fmt(k.get("warnings")))
    metric(c[3], "Warning before breakdown", fmt(k.get("last_lead_s"), "s"), "last warning (demo time)")
    st.markdown("**Vibration per asset** (mm/s, average per 10 s window)")
    line(windows(K, "vibration_mm_s"), title="mm/s",
         rules=[(4.5, "#C98A00", "warning 4.5 mm/s"), (7.1, "#E0161E", "alarm 7.1 mm/s")])
    alert_table(K)
    assets = live(K)
    if not assets.empty:
        st.markdown("**Assets, live**")
        st.dataframe(assets.sort_values("ewma", ascending=False), hide_index=True, use_container_width=True,
                     column_config={"predicted_failure_s": st.column_config.NumberColumn("breakdown in (s)")})
    batch_vs_stream(K, "the drift is seen from the first minutes of the trend, with a predicted breakdown time: "
                       "maintenance is planned instead of an unplanned stop. In the demo, hours of wear are "
                       "compressed into about two minutes; thresholds are illustrative.")


live_view()
