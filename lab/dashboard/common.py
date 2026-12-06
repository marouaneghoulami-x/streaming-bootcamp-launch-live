"""Shared helpers of the dashboard: read the serving DB, format numbers, common page blocks."""
import json
import time

import altair as alt
import pandas as pd
import streamlit as st

from streamsim.catalog import COMPANIES
from streamsim.log import DATA
from streamsim.sink import connect

REFRESH = "2s"
NAVY, GREEN, RED, AMBER, GREY = "#0B2454", "#0B7C62", "#E0161E", "#C98A00", "#6B7280"


@st.cache_resource
def con():
    for _ in range(60):  # the processor creates the DB on its first batch
        if (DATA / "serving.db").exists():
            return connect(readonly=True)
        time.sleep(1)
    st.error("No data yet: is the processor running? (docker compose logs processor)")
    st.stop()


def q(sql, *args):
    return pd.read_sql_query(sql, con(), params=args)


def kpis(company):
    df = q("SELECT name, value FROM kpis WHERE company = ?", company)
    return dict(zip(df["name"], df["value"], strict=True))


def live(company):
    df = q("SELECT payload FROM live WHERE company = ?", company)
    return pd.DataFrame([json.loads(p) for p in df["payload"]])


def windows(company, metric, minutes=5):
    df = q("SELECT dim, window_start, value FROM windows WHERE company = ? AND metric = ? AND window_start > ? "
           "ORDER BY window_start", company, metric, time.time() - minutes * 60)
    df["time"] = pd.to_datetime(df["window_start"], unit="s").dt.tz_localize("UTC").dt.tz_convert("Africa/Casablanca")
    return df


def alerts(company=None, limit=8):
    sql = ("SELECT company, detected_at, event_time, severity, title, detail FROM alerts "
           + ("WHERE company = ? " if company else "") + "ORDER BY id DESC LIMIT ?")
    df = q(sql, *([company] if company else []), limit)
    if df.empty:
        return df
    df["detected"] = pd.to_datetime(df["detected_at"], unit="s").dt.tz_localize("UTC").dt.tz_convert(
        "Africa/Casablanca").dt.strftime("%H:%M:%S")
    df["latency_s"] = (df["detected_at"] - df["event_time"]).clip(lower=0).round(1)
    return df


def fmt(v, unit="", digits=0):
    if v is None:
        return "–"
    s = f"{v:,.{digits}f}".replace(",", " ")
    return f"{s} {unit}".strip()


def metric(col, label, value, note=None):
    """st.metric + a small grey note (st.metric's delta would draw an arrow, misleading for a plain note)."""
    col.metric(label, value)
    if note:
        col.caption(note)


def line(df, y="value", color="dim", title="", rules=()):
    if df.empty:
        st.info("Waiting for the first windows...")
        return
    base = alt.Chart(df).mark_line(point=False, strokeWidth=2).encode(
        x=alt.X("time:T", title=None, axis=alt.Axis(format="%H:%M:%S")),
        y=alt.Y(f"{y}:Q", title=title), color=alt.Color(f"{color}:N", title=None, legend=alt.Legend(orient="bottom")))
    layers = [base]
    for value, colour, label in rules:
        layers.append(alt.Chart(pd.DataFrame({"v": [value], "l": [label]})).mark_rule(
            strokeDash=[6, 4], color=colour).encode(y="v:Q", tooltip="l:N"))
    st.altair_chart(alt.layer(*layers).properties(height=260), use_container_width=True)


def header(key):
    c = COMPANIES[key]
    st.title(f"{c['icon']} {c['name']}")
    st.markdown(f"**{c['domain']}** · {c['use_case']}")
    st.caption(f"Illustrative scenario with simulated data: not {c['name']}'s real data, systems or figures. "
               f"Topic `{c['topic']}`: each record is {c['event']}.")


def why_and_inject(key):
    c = COMPANIES[key]
    left, right = st.columns([3, 1])
    with left:
        st.markdown("**Why this needs streaming**")
        st.markdown("\n".join(f"- {w}" for w in c["why"]))
    with right:
        st.markdown("**Live demo**")
        if st.button("⚡ Inject an incident", key=f"inject-{key}", use_container_width=True, type="primary"):
            (DATA / "control").mkdir(parents=True, exist_ok=True)
            (DATA / "control" / f"{key}.inject").write_text(str(time.time()))
            st.toast("Incident sent to the producer: watch the alerts in a few seconds")
        st.caption("Incidents also start automatically, one company at a time.")


def alert_table(key):
    df = alerts(key)
    st.markdown("**Alerts produced by the stream job**")
    if df.empty:
        st.caption("No alert yet. Inject an incident, or wait for the automatic one.")
        return
    st.dataframe(df[["detected", "latency_s", "severity", "title", "detail"]], hide_index=True,
                 use_container_width=True, column_config={
                     "latency_s": st.column_config.NumberColumn("event → alert (s)", format="%.1f")})


def batch_vs_stream(key, streaming_text):
    st.markdown("**Batch vs streaming, for this use case**")
    a, b = st.columns(2)
    a.error(f"**Batch** · {COMPANIES[key]['batch']}")
    b.success(f"**Streaming** · {streaming_text}")
