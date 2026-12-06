import streamlit as st

from common import REFRESH, alert_table, batch_vs_stream, fmt, header, kpis, line, live, metric, why_and_inject, windows

K = "marjane"
header(K)
why_and_inject(K)


@st.fragment(run_every=REFRESH)
def live_view():
    k = kpis(K)
    c = st.columns(4)
    metric(c[0], "Sales since start", fmt(k.get("sales_mad"), "MAD"))
    metric(c[1], "Checkout lines", fmt(k.get("lines")))
    metric(c[2], "Stock-out alerts", fmt(k.get("stockout_alerts")))
    metric(c[3], "Lost sales avoided (estimate)", fmt(k.get("lost_sales_avoided_mad"), "MAD"),
                "shelf refilled in 15 min instead of 2 h")
    st.markdown("**Sales per store** (MAD per 10 s window)")
    df = windows(K, "sales_mad")
    line(df[df["dim"] != "All stores"] if not df.empty else df, title="MAD")
    alert_table(K)
    board = live(K)
    if not board.empty:
        st.markdown("**Products selling fast or running low**")
        st.dataframe(board.sort_values("units_per_min", ascending=False), hide_index=True, use_container_width=True)
    batch_vs_stream(K, "the stock-out is predicted minutes before the shelf is empty (stock = last count - sales "
                       "since), so the shelf is refilled during the promotion. The demo store sells about 60x faster "
                       "than a real one.")


live_view()
