import streamlit as st

from common import REFRESH, alert_table, batch_vs_stream, fmt, header, kpis, line, metric, why_and_inject, windows

K = "cdm"
header(K)
why_and_inject(K)


@st.fragment(run_every=REFRESH)
def live_view():
    k = kpis(K)
    c = st.columns(5)
    metric(c[0], "Transactions scored", fmt(k.get("transactions")))
    metric(c[1], "Volume", fmt(k.get("volume_mad"), "MAD"))
    metric(c[2], "Cards blocked", fmt(k.get("cards_blocked")))
    metric(c[3], "Fraud stopped", fmt(k.get("fraud_blocked_mad"), "MAD"),
                f"{fmt(k.get('fraud_passed_mad'), 'MAD')} passed before the block")
    metric(c[4], "Detection time", fmt(k.get("last_latency_s"), "s", 1), "from the first fraudulent payment")
    a, b = st.columns(2)
    with a:
        st.markdown("**Transactions per 10 s window** (event time)")
        line(windows(K, "transactions"), title="transactions")
    with b:
        st.markdown("**Amount refused on blocked cards, per 10 s**")
        line(windows(K, "blocked_mad"), title="MAD")
    alert_table(K)
    total = k.get("fraud_total_mad", 0)
    batch_vs_stream(K, f"the card is blocked {fmt(k.get('last_latency_s'), 's', 1)} after the first fraudulent "
                       f"payment: {fmt(k.get('fraud_blocked_mad'), 'MAD')} refused out of {fmt(total, 'MAD')} "
                       "attempted. With a nightly batch, all of it would have been paid out.")


live_view()
