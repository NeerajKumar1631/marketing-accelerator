"""Page 1 · Overview: funnel, KPI tiles, 7-day rolling trend, segment filter (PDF page 1, demo beat 1)."""
import plotly.graph_objects as go
import streamlit as st

from lib import db
from lib.ui import ALL, BRAND_COLOR, GREY, footer, kpi_tile, num, page_header, pct

segment = st.session_state.get("segment", ALL)
page_header("Overview", f"How the email programme performs · **{segment}**")

# ── KPI tiles: one row from gold_kpi_summary (+ the total row, to show the difference) ─────────────────
kpis = db.query(
    f"SELECT * FROM {db.table('gold_kpi_summary')} WHERE segment IN (:segment, 'All Segments')",
    {"segment": segment},
)
row = kpis[kpis["segment"] == segment].iloc[0]
total = kpis[kpis["segment"] == ALL].iloc[0]


def vs_all(col, decimals=1):
    """Difference to the whole programme in percentage points (only when a segment is selected)."""
    if segment == ALL:
        return None
    return f"{100 * (float(row[col]) - float(total[col])):+.{decimals}f} pts vs all segments"


c1, c2, c3, c4 = st.columns(4)
with c1:
    kpi_tile("kpi-delivered", "Emails delivered", num(row["delivered"]),
             help_text=f"{pct(row['delivery_rate'])} of {num(row['sent'])} sent · "
                       f"{row['campaigns']} campaigns")
with c2:
    kpi_tile("kpi-open-rate", "Open rate", pct(row["open_rate"]), vs_all("open_rate"),
             "Unique opens ÷ delivered")
with c3:
    kpi_tile("kpi-click-rate", "Click rate (CTR)", pct(row["click_rate"], 2), vs_all("click_rate", 2),
             "Unique clicks ÷ delivered")
with c4:
    kpi_tile("kpi-click-to-open", "Click-to-open rate", pct(row["click_to_open_rate"]),
             vs_all("click_to_open_rate"), "Unique clicks ÷ unique opens: how good the content is once opened")

st.caption(f"Unsubscribe rate {pct(row['unsubscribe_rate'], 2)} · Spam complaint rate {pct(row['spam_rate'], 3)} · "
           f"Cost per click ${float(row['cost_per_click']):,.2f} · Total spend ${float(row['total_cost']):,.0f}")

# ── Funnel + 7-day rolling trend ───────────────────────────────────────────────────────────────────────
left, right = st.columns([2, 3])

with left, st.container(border=True, key="demo-funnel"):
    st.subheader("Funnel")
    stages = ["Sent", "Delivered", "Opened", "Clicked"]
    values = [int(row[c]) for c in ["sent", "delivered", "opened", "clicked"]]
    fig = go.Figure(go.Funnel(y=stages, x=values, textinfo="value+percent initial",
                              marker={"color": BRAND_COLOR}))
    fig.update_layout(height=320, margin=dict(l=10, r=10, t=10, b=10))
    st.plotly_chart(fig)
    st.caption("Distinct contacts at each stage. % = share of emails sent.")

with right, st.container(border=True, key="demo-trend"):
    st.subheader("7-day rolling trend")
    metric = st.radio("Metric", ["Open rate", "Click rate"], horizontal=True, key="demo-trend-metric",
                      label_visibility="collapsed")
    trend = db.query(
        f"""SELECT day, daily_open_rate, rolling_7d_open_rate, rolling_7d_click_rate,
                   try_divide(clicked, delivered) AS daily_click_rate
            FROM {db.table('gold_daily_engagement')} WHERE segment = :segment ORDER BY day""",
        {"segment": segment},
    )
    daily, rolling = (("daily_open_rate", "rolling_7d_open_rate") if metric == "Open rate"
                      else ("daily_click_rate", "rolling_7d_click_rate"))
    fig = go.Figure()
    fig.add_scatter(x=trend["day"], y=trend[daily], name="Daily", mode="lines",
                    line=dict(color=GREY, width=1))
    fig.add_scatter(x=trend["day"], y=trend[rolling], name="7-day rolling", mode="lines",
                    line=dict(color=BRAND_COLOR, width=3))
    fig.update_layout(height=300, margin=dict(l=10, r=10, t=10, b=10), yaxis_tickformat=".0%",
                      legend=dict(orientation="h", y=1.1), hovermode="x unified")
    st.plotly_chart(fig)
    st.caption("Rolling rate = Σ opened (or clicked) over 7 days ÷ Σ delivered over 7 days. "
               "The daily line is noisy; read the rolling line.")

fresh = db.query(f"SELECT MAX(_processed_at) AS ts FROM {db.table('gold_kpi_summary')}")["ts"].iloc[0]
footer(f"Source: {db.CATALOG}.{db.SCHEMA}.gold_kpi_summary & gold_daily_engagement · refreshed {fresh:%Y-%m-%d %H:%M} · "
       "every number on this page is verified by tests/reconcile.sql · synthetic demo data")
