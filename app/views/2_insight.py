"""Page 2 · Insight: best/worst campaign leaderboard + AI feedback sentiment and themes (demo beats 2–3)."""
import plotly.express as px
import streamlit as st

from lib import db
from lib.ui import ALL, BRAND_COLOR, GREEN, GREY, RED, footer, page_header, pct

segment = st.session_state.get("segment", ALL)
SEGMENT_FILTER = "(:segment = 'All Segments' OR {col} = :segment)"
params = {"segment": segment}
page_header("Insight", f"Which campaigns win, which fail, and what customers say about them · **{segment}**")

# ── Leaderboard ────────────────────────────────────────────────────────────────────────────────────────
camps = db.query(
    f"""SELECT campaign_id, campaign_name, target_segment, subject_line, delivered,
               open_rate, click_rate, cost_per_click, feedback_count
        FROM {db.table('gold_campaign_performance')}
        WHERE eligible_for_ranking AND {SEGMENT_FILTER.format(col='target_segment')}""",
    params,
)
best = camps.sort_values(["click_rate", "campaign_id"], ascending=[False, True]).head(5)
worst = camps.sort_values(["click_rate", "campaign_id"], ascending=[True, True]).head(5)


def leaderboard(df):
    view = df.assign(open_pct=100 * df["open_rate"], ctr_pct=100 * df["click_rate"],
                     cpc=df["cost_per_click"].astype(float))
    st.dataframe(
        view[["campaign_id", "campaign_name", "subject_line", "delivered", "open_pct", "ctr_pct", "cpc",
              "feedback_count"]],
        hide_index=True, width="stretch",
        column_config={
            "campaign_id": "ID", "campaign_name": "Campaign", "subject_line": "Subject line",
            "delivered": st.column_config.NumberColumn("Delivered", format="%d"),
            "open_pct": st.column_config.NumberColumn("Open rate", format="%.1f%%"),
            "ctr_pct": st.column_config.NumberColumn("CTR", format="%.2f%%"),
            "cpc": st.column_config.NumberColumn("Cost / click", format="$%.2f"),
            "feedback_count": st.column_config.NumberColumn("Comments", format="%d"),
        },
    )


st.caption("Ranked by click rate (CTR) among campaigns with at least 500 delivered emails.")
col_best, col_worst = st.columns(2)
with col_best, st.container(border=True, key="demo-leaderboard-best"):
    st.subheader("🏆 Top 5 campaigns")
    leaderboard(best)
with col_worst, st.container(border=True, key="demo-leaderboard-worst"):
    st.subheader("⚠️ Bottom 5 campaigns")
    leaderboard(worst)

# ── Spotlight: the weakest campaign and why ────────────────────────────────────────────────────────────
if not worst.empty:
    w = worst.iloc[0]
    avg = db.query(f"SELECT click_rate FROM {db.table('gold_kpi_summary')} WHERE segment = :segment",
                   params)["click_rate"].iloc[0]
    fb = db.query(f"SELECT * FROM {db.table('gold_campaign_feedback_summary')} WHERE campaign_id = :cid",
                  {"cid": w["campaign_id"]})
    with st.container(border=True, key="demo-weakest-campaign"):
        st.subheader(f"🔦 Weakest campaign: {w['campaign_name']} ({w['campaign_id']})")
        st.markdown(f"**Subject line:** “{w['subject_line']}”")
        m1, m2, m3 = st.columns(3)
        m1.metric("Click rate", pct(w["click_rate"], 2),
                  f"{100 * (float(w['click_rate']) - float(avg)):+.2f} pts vs average", delta_color="normal")
        if not fb.empty:
            f = fb.iloc[0]
            m2.metric("Negative comments", f"{int(f['negative_count'])} of {int(f['feedback_count'])}")
            m3.metric("Top complaint", str(f["top_negative_theme"] or "–").capitalize())
            if f["ai_complaint_summary"]:
                st.info(f"**AI summary of customer comments:** {f['ai_complaint_summary']}", icon="🤖")
        else:
            m2.metric("Negative comments", "0")

# ── Feedback: sentiment + themes (AI-labelled in Step 5) ───────────────────────────────────────────────
st.header("What customers say")
acc = db.query(f"""SELECT task, accuracy FROM {db.table('gold_ai_eval_metrics')} WHERE chosen
                   QUALIFY ROW_NUMBER() OVER (PARTITION BY task ORDER BY run_ts DESC) = 1""")
acc_text = " · ".join(f"{r.task} accuracy {pct(r.accuracy, 0)}" for r in acc.itertuples())
st.caption(f"Sentiment and themes are assigned by AI (`ai_analyze_sentiment` / `ai_classify` / `ai_query`), "
           f"measured against a labelled sample: {acc_text}.")

col_sent, col_theme = st.columns([2, 3])
with col_sent, st.container(border=True, key="demo-sentiment"):
    st.subheader("Sentiment")
    sent = db.query(f"""SELECT sentiment, COUNT(*) AS comments FROM {db.table('gold_feedback_insights')}
                        WHERE {SEGMENT_FILTER.format(col='segment')} GROUP BY sentiment""", params)
    fig = px.pie(sent, names="sentiment", values="comments", hole=0.55, color="sentiment",
                 color_discrete_map={"negative": RED, "positive": GREEN, "neutral": GREY, "unclassified": "#D0D7DE"})
    fig.update_layout(height=300, margin=dict(l=10, r=10, t=10, b=10), legend=dict(orientation="h"))
    st.plotly_chart(fig)

with col_theme, st.container(border=True, key="demo-themes"):
    st.subheader("Top complaint themes")
    themes = db.query(f"""SELECT theme, COUNT(*) AS comments FROM {db.table('gold_feedback_insights')}
                          WHERE is_negative AND {SEGMENT_FILTER.format(col='segment')}
                          GROUP BY theme ORDER BY comments DESC""", params)
    fig = px.bar(themes.sort_values("comments"), x="comments", y="theme", orientation="h",
                 color_discrete_sequence=[RED])
    fig.update_layout(height=300, margin=dict(l=10, r=10, t=10, b=10), yaxis_title=None, xaxis_title="Negative comments")
    st.plotly_chart(fig)

# ── Drill-down: read the actual comments ───────────────────────────────────────────────────────────────
with st.container(border=True, key="demo-feedback-drilldown"):
    st.subheader("Read the comments")
    options = db.query(f"""SELECT DISTINCT campaign_id, campaign_name FROM {db.table('gold_feedback_insights')}
                           WHERE {SEGMENT_FILTER.format(col='segment')} ORDER BY campaign_id""", params)
    labels = [f"{r.campaign_id} · {r.campaign_name}" for r in options.itertuples()]
    default = next((i for i, r in enumerate(options.itertuples())
                    if not worst.empty and r.campaign_id == worst.iloc[0]["campaign_id"]), 0)
    choice = st.selectbox("Campaign", labels, index=default, key="demo-feedback-campaign") if labels else None
    if choice:
        comments = db.query(f"""SELECT feedback_text, sentiment, theme, source, created_day
                                FROM {db.table('gold_feedback_insights')} WHERE campaign_id = :cid
                                ORDER BY is_negative DESC, created_day""", {"cid": choice.split(" · ")[0]})
        st.dataframe(comments, hide_index=True, width="stretch",
                     column_config={"feedback_text": st.column_config.TextColumn("Comment", width="large"),
                                    "created_day": "Date"})

footer("Sources: gold_campaign_performance, gold_campaign_feedback_summary, gold_feedback_insights, "
       "gold_ai_eval_metrics · synthetic demo data")
