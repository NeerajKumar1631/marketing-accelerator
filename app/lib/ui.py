"""Shared look and feel: white-label header, number formatting, KPI tiles and data-demo-id tagging."""
from __future__ import annotations

import os

import streamlit as st
import streamlit.components.v1 as components

CLIENT_NAME = os.getenv("CLIENT_NAME", "Northwind Outfitters (demo)")
BRAND_COLOR = os.getenv("BRAND_COLOR", "#1F6FEB")
GREY = "#9AA4B2"
RED = "#D1242F"
GREEN = "#1A7F37"
ALL = "All Segments"
DEMO_MODE_DEFAULT = os.getenv("DEMO_MODE_DEFAULT", "true").lower() == "true"


def client_name() -> str:
    """White-label: the presenter can override the client name in the sidebar (default from app.yaml)."""
    return st.session_state.get("demo-client-name") or CLIENT_NAME


def demo_mode() -> bool:
    """Demo Mode = use pre-generated, pre-checked results (instant, can't fail). Off = call AI live."""
    return st.session_state.get("demo-mode-toggle", DEMO_MODE_DEFAULT)


def md(text: str) -> str:
    """Escape characters Streamlit markdown would interpret ($ starts LaTeX)."""
    return text.replace("$", "\\$")


def pct(x, decimals: int = 1) -> str:
    """0.2734 -> '27.3%'. Gold stores rates as fractions; the app only formats them."""
    return "–" if x is None else f"{100 * float(x):.{decimals}f}%"


def num(x) -> str:
    return "–" if x is None else f"{int(x):,}"


def page_header(title: str, subtitle: str) -> None:
    badge = " · 🎬 Demo Mode" if demo_mode() else " · 🔴 Live AI"
    st.caption(f"{client_name()} · Campaign Intelligence{badge}")
    st.title(title)
    st.write(subtitle)


def kpi_tile(demo_id: str, label: str, value: str, delta: str | None = None, help_text: str | None = None,
             delta_color: str = "normal") -> None:
    """One bordered KPI tile. `demo_id` becomes the element's data-demo-id (see tag_demo_elements)."""
    with st.container(border=True, key=f"demo-{demo_id}"):
        st.metric(label, value, delta=delta, help=help_text, delta_color=delta_color)


def tag_demo_elements() -> None:
    """PDF requirement: every element the demo touches has a data-demo-id attribute.

    Streamlit gives each container/widget created with key="demo-xyz" a CSS class "st-key-demo-xyz".
    This small script copies that into data-demo-id="xyz" so demo scripts and screen recorders
    (Step 11) can find elements reliably. It re-runs whenever Streamlit redraws the page.
    """
    components.html(
        """
        <script>
        const doc = window.parent.document;
        function tag() {
          doc.querySelectorAll('[class*="st-key-demo-"]').forEach(el => {
            const cls = [...el.classList].find(c => c.startsWith('st-key-demo-'));
            if (cls) el.setAttribute('data-demo-id', cls.replace('st-key-demo-', ''));
          });
        }
        tag();
        new MutationObserver(tag).observe(doc.body, {childList: true, subtree: true});
        </script>
        """,
        height=0,
    )


def footer(note: str) -> None:
    st.divider()
    st.caption(note)
