"""Ask Your Data: talk to the Genie space through the Genie Conversation API.

The app's service principal needs "Can run" on the Genie space (add it as an app resource) and SELECT on
the tables (already granted). Genie writes the SQL; we run it on the warehouse with the app's read-only
permissions, so a generated query can never change data.
"""
from __future__ import annotations

import os

from lib import llm

SPACE_ID = os.getenv("GENIE_SPACE_ID", "")


def ask(question: str, conversation_id: str | None = None) -> dict:
    """Send a question (or a follow-up in the same conversation). Returns text, SQL and the conversation id."""
    w = llm.client()
    if conversation_id:
        msg = w.genie.create_message_and_wait(SPACE_ID, conversation_id, question)
    else:
        msg = w.genie.start_conversation_and_wait(SPACE_ID, question)
    text, sql, description = None, None, None
    for att in msg.attachments or []:
        if getattr(att, "text", None) and att.text.content:
            text = att.text.content
        if getattr(att, "query", None) and att.query.query:
            sql, description = att.query.query, att.query.description
    return dict(conversation_id=msg.conversation_id, text=text, sql=sql, description=description)


def space_url() -> str:
    host = llm.client().config.host.rstrip("/")
    return f"{host}/genie/rooms/{SPACE_ID}"
