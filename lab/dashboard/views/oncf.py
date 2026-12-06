import streamlit as st

from common import REFRESH, alert_table, batch_vs_stream, fmt, header, kpis, line, live, metric, why_and_inject, windows

K = "oncf"
header(K)
why_and_inject(K)


@st.fragment(run_every=REFRESH)
def live_view():
    k = kpis(K)
    c = st.columns(4)
    metric(c[0], "Trains running", fmt(k.get("trains")))
    metric(c[1], "On time (< 5 min)", fmt(k.get("on_time_pct"), "%", 0))
    metric(c[2], "Passengers notified", fmt(k.get("passengers_notified")))
    metric(c[3], "Event → notification", fmt(k.get("last_notify_s"), "s", 1), "last notification")
    st.markdown("**Average delay per line** (minutes, per 10 s window)")
    line(windows(K, "avg_delay_min"), title="minutes", rules=[(10, "#E0161E", "notify passengers at 10 min")])
    alert_table(K)
    board = live(K)
    if not board.empty:
        st.markdown("**Live departures board** (most delayed first)")
        st.dataframe(board.sort_values("delay_min", ascending=False).head(12), hide_index=True,
                     use_container_width=True)
    batch_vs_stream(K, "every passenger of a delayed train is notified seconds after the delay crosses 10 minutes, "
                       "and a disruption is declared as soon as 3 trains of the same line are late.")


live_view()
