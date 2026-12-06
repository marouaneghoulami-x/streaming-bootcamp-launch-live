import streamlit as st

from common import REFRESH, alert_table, batch_vs_stream, fmt, header, kpis, line, live, metric, why_and_inject, windows

K = "orange"
header(K)
why_and_inject(K)


@st.fragment(run_every=REFRESH)
def live_view():
    k = kpis(K)
    c = st.columns(5)
    metric(c[0], "Cells monitored", fmt(k.get("cells")))
    metric(c[1], "KPI reports processed", fmt(k.get("reports")))
    metric(c[2], "Cells degraded now", fmt(k.get("cells_degraded")))
    metric(c[3], "Users affected now", fmt(k.get("users_affected")))
    metric(c[4], "Time to detect", fmt(k.get("last_mttd_s"), "s", 1), "last incident")
    a, b = st.columns(2)
    with a:
        st.markdown("**Dropped-call rate per city** (%, average per 10 s window)")
        line(windows(K, "drop_rate_pct"), title="%", rules=[(5, "#E0161E", "alert threshold 5%")])
    with b:
        st.markdown("**Throughput per city** (Mbps, average per 10 s window)")
        line(windows(K, "throughput_mbps"), title="Mbps")
    alert_table(K)
    cells = live(K)
    if not cells.empty:
        st.markdown("**Cells, live** (worst first)")
        st.dataframe(cells.sort_values("drop_rate_pct", ascending=False).head(12), hide_index=True,
                     use_container_width=True)
    batch_vs_stream(K, f"the cluster is detected {fmt(k.get('last_mttd_s'), 's', 1)} after the first bad report "
                       "and the on-call engineer is paged while the customers are still on the phone.")


live_view()
