"""Page 4 · Ask Your Data: the Genie space inside the app, with the curated questions as buttons.

Demo Mode: curated questions are answered instantly from their trusted SQL (genie_curated_questions, Step 7).
Live Mode: any question goes to the Genie space through the Genie Conversation API; follow-ups keep context.
"""
import re

import streamlit as st

from lib import db, genie
from lib.ui import demo_mode, md, page_header

page_header("Ask Your Data", "Ask anything about the campaigns in plain English. Genie writes the SQL; you see it.")

curated = db.query(f"SELECT question_no, question, topic, trusted_sql FROM {db.table('genie_curated_questions')} "
                   "ORDER BY question_no")
trusted = dict(zip(curated["question"], curated["trusted_sql"]))
history = st.session_state.setdefault("ask_history", [])


def full_names(sql: str) -> str:
    """Trusted SQL uses short table names; the app needs catalog.schema.table."""
    return re.sub(r"\b(FROM|JOIN)\s+(gold_\w+)", lambda m: f"{m.group(1)} {db.table(m.group(2))}", sql)


def answer(question: str) -> dict:
    if demo_mode():
        if question in trusted:
            sql = full_names(trusted[question])
            return dict(question=question, text="Answer from the trusted SQL for this curated question.",
                        sql=sql, data=db.query(sql), source="🎬 Demo Mode · trusted SQL")
        return dict(question=question, text="In Demo Mode only the suggested questions are answered. Switch off "
                    "🎬 Demo Mode in the sidebar to ask Genie anything.", sql=None, data=None, source="🎬 Demo Mode")
    res = genie.ask(question, st.session_state.get("genie_conversation_id"))
    st.session_state["genie_conversation_id"] = res["conversation_id"]
    data = db.query(res["sql"]) if res["sql"] else None   # runs with the app's read-only permissions
    return dict(question=question, text=res["text"] or res["description"] or "Here is what I found.",
                sql=res["sql"], data=data, source="🔴 Live · Genie space")


# ── Suggested questions (the curated list from Step 7) ─────────────────────────────────────────────────
with st.container(border=True, key="demo-ask-suggestions"):
    st.markdown("**Suggested questions**")
    cols = st.columns(2)
    for i, row in enumerate(curated.itertuples()):
        if cols[i % 2].button(row.question, key=f"demo-ask-q{row.question_no}", width="stretch"):
            st.session_state["_pending_question"] = row.question

typed = st.chat_input("Ask a question about your campaigns…", key="demo-ask-input")
question = typed or st.session_state.pop("_pending_question", None)

if question:
    try:
        with st.spinner("Thinking…" if demo_mode() else "Genie is writing and running SQL… (10–30 s)"):
            history.append(answer(question))
    except Exception as e:
        history.append(dict(question=question, sql=None, data=None, source="⚠️ Error",
                            text=f"Genie is unavailable right now ({str(e).splitlines()[0][:160]}). "
                                 "Switch on 🎬 Demo Mode to use the curated answers."))

# ── Conversation ───────────────────────────────────────────────────────────────────────────────────────
with st.container(key="demo-ask-conversation"):
    for item in history:
        with st.chat_message("user"):
            st.write(item["question"])
        with st.chat_message("assistant", avatar="🧞"):
            st.markdown(md(item["text"]))
            if item["data"] is not None:
                st.dataframe(item["data"].head(1000), hide_index=True, width="stretch")
            if item["sql"]:
                with st.expander("Show the SQL"):
                    st.code(item["sql"], language="sql")
            st.caption(item["source"])

c1, c2 = st.columns([1, 3])
if history and c1.button("🧹 New conversation", key="demo-ask-clear"):
    st.session_state["ask_history"] = []
    st.session_state.pop("genie_conversation_id", None)
    st.rerun()
if genie.SPACE_ID and not demo_mode():
    try:
        c2.link_button("Open this space in Genie ↗", genie.space_url())
    except Exception:
        pass
