"""Campaign Intelligence & GenAI Copy Studio: entry point.

Run on Databricks Apps with `streamlit run app.py` (see app.yaml). This file sets up the page, the shared
sidebar (segment filter, Demo Mode, Reset, white-label name) and the navigation between the 4 pages.
"""
import streamlit as st

from lib import db
from lib.ui import ALL, CLIENT_NAME, DEMO_MODE_DEFAULT, client_name, demo_mode, tag_demo_elements

st.set_page_config(page_title="Campaign Intelligence", page_icon="📬", layout="wide")

# Defaults for the sidebar controls (set once per browser session, and again after Reset)
st.session_state.setdefault("demo-mode-toggle", DEMO_MODE_DEFAULT)
st.session_state.setdefault("demo-client-name", CLIENT_NAME)


def reset_demo():
    """Reset = a clean start for the next demo: default filters, Demo Mode on, no chat history, fresh data."""
    for key in list(st.session_state.keys()):
        del st.session_state[key]
    st.session_state["demo-mode-toggle"] = DEMO_MODE_DEFAULT
    st.session_state["demo-client-name"] = CLIENT_NAME
    st.session_state["_go_home"] = True
    st.cache_data.clear()


# ── Shared sidebar: available on every page ────────────────────────────────────────────────────────────
with st.sidebar:
    st.markdown(f"### 📬 {client_name()}")
    st.caption("Campaign Intelligence & GenAI Copy Studio")

    segments = db.query(f"SELECT segment FROM {db.table('gold_kpi_summary')} ORDER BY is_total DESC, segment")
    st.selectbox("Segment", segments["segment"].tolist(), key="demo-segment-filter",
                 help="Filters every page. 'All Segments' = the whole programme.")
    st.session_state["segment"] = st.session_state.get("demo-segment-filter", ALL)

    st.divider()
    st.toggle("🎬 Demo Mode", key="demo-mode-toggle",
              help="On: Copy Studio and Ask Your Data show pre-generated, pre-checked answers instantly. "
                   "Off: they call the LLM and Genie live.")
    st.button("↺ Reset demo", key="demo-reset", on_click=reset_demo, width="stretch",
              help="Back to Overview, All Segments, Demo Mode on, chat cleared, data reloaded.")
    with st.expander("White-label"):
        st.text_input("Client name", key="demo-client-name",
                      help="Shown on every page and used in the Copy Studio prompt. Default comes from app.yaml.")
    st.caption("🎬 Demo Mode" if demo_mode() else "🔴 Live AI: answers are generated now")

# ── Navigation ─────────────────────────────────────────────────────────────────────────────────────────
pages = [
    st.Page("views/1_overview.py", title="Overview", icon="📊", default=True),
    st.Page("views/2_insight.py", title="Insight", icon="🔎"),
    st.Page("views/3_copy_studio.py", title="Copy Studio", icon="✍️"),
    st.Page("views/4_ask_your_data.py", title="Ask Your Data", icon="💬"),
]
nav = st.navigation(pages)
if st.session_state.pop("_go_home", False):
    st.switch_page(pages[0])
nav.run()
tag_demo_elements()
