"""Streamlit entry point:  streamlit run dashboard/app.py   (from lab/, with PYTHONPATH=. and STREAM_DIR set)"""
import sys
from pathlib import Path

import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))  # common.py
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # streamsim/

from streamsim.catalog import COMPANIES  # noqa: E402

st.set_page_config(page_title="Streaming in action", page_icon="📡", layout="wide")
views = Path(__file__).resolve().parent / "views"
pages = [st.Page(views / "overview.py", title="Overview: the pipeline", icon="📡", default=True)]
pages += [st.Page(views / f"{k}.py", title=f"{c['name']} · {c['domain']}", icon=c["icon"], url_path=k)
          for k, c in COMPANIES.items()]
st.navigation(pages).run()
st.sidebar.caption("DataMaroc Bootcamps · Streaming Data Engineer live · simulated data, illustrative scenarios")
