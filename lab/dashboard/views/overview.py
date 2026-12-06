import json
import time
from pathlib import Path

import pandas as pd
import streamlit as st
import streamlit.components.v1 as components

from common import REFRESH, alerts, con, fmt, metric, q
from streamsim.catalog import COMPANIES
from streamsim.log import DATA

st.title("📡 Streaming in action: 5 Moroccan use cases")
st.markdown("Five companies, five domains, one pattern: **events → topic → stream processing → serving → action**, "
            "in seconds. Everything below is a **simulation** running on your laptop: the broker and the stream "
            "engine are small Python programs that behave like Kafka and Spark Structured Streaming.")

st.markdown("#### 🔍 Inside the stream: pick a topic and follow the messages")
st.caption("Each chip is a message in a partition (its offset); it turns green once the processor has committed it. "
           "One message at a time goes through the stages of the stream job, written as the PySpark Structured "
           "Streaming code that would do the same thing, with the real output of each stage for that message.")
FLOW = (Path(__file__).resolve().parent.parent / "flow.html").read_text(encoding="utf-8")
TOPICS = [{"id": k, "name": c["name"], "icon": c["icon"], "topic": c["topic"]} for k, c in COMPANIES.items()]
components.html(FLOW.replace("__TOPICS__", json.dumps(TOPICS, ensure_ascii=False)), height=900, scrolling=False)


@st.fragment(run_every=REFRESH)
def pipeline():
    con()
    prod = json.loads((DATA / "producer.json").read_text()) if (DATA / "producer.json").exists() else {}
    last = q("SELECT * FROM batches ORDER BY batch_id DESC LIMIT 1")
    off = q("SELECT topic, partition, end_offset, committed, end_offset - committed AS lag FROM offsets "
            "ORDER BY topic, partition")
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Events per second", fmt(prod.get("events_per_s"), digits=1))
    c2.metric("Events in the topics", fmt(off["end_offset"].sum() if not off.empty else 0))
    c3.metric("Consumer lag", fmt(off["lag"].sum() if not off.empty else 0, "records"))
    if not last.empty:
        metric(c4, "Last micro-batch", f"#{int(last['batch_id'][0])}",
               f"{int(last['records'][0])} records in {last['duration_ms'][0]:.0f} ms")
        metric(c5, "Late events dropped", fmt(last["late_dropped"][0]), "older than the watermark (15 s)")
    left, right = st.columns([3, 2])
    with left:
        st.markdown("**Latest alerts, all companies**")
        df = alerts(limit=10)
        if not df.empty:
            df["company"] = df["company"].map(lambda c: f"{COMPANIES[c]['icon']} {COMPANIES[c]['name']}")
            st.dataframe(df[["detected", "company", "title", "latency_s"]], hide_index=True,
                         use_container_width=True, column_config={
                             "latency_s": st.column_config.NumberColumn("event → alert (s)", format="%.1f")})
        else:
            st.caption("No alert yet: the first automatic incident starts about 20 s after launch.")
    with right:
        st.markdown("**Topics, partitions, offsets** (like `kafka-consumer-groups --describe`)")
        st.dataframe(off, hide_index=True, use_container_width=True, height=300)
    hist = q("SELECT ts, records, duration_ms FROM batches WHERE ts > ? ORDER BY ts", time.time() - 300)
    if not hist.empty:
        hist["time"] = pd.to_datetime(hist["ts"], unit="s")
        st.markdown("**Records per micro-batch** (last 5 minutes)")
        st.bar_chart(hist, x="time", y="records", height=180, color="#0B7C62")


pipeline()

st.markdown("### The five use cases")
cols = st.columns(5)
for col, c in zip(cols, COMPANIES.values(), strict=True):
    with col:
        st.markdown(f"#### {c['icon']} {c['name']}")
        st.caption(c["domain"])
        st.write(c["use_case"])
st.caption("Illustrative scenarios with simulated data, built for teaching: they do not show the real data, "
           "systems or figures of these companies.")
