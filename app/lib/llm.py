"""Calls to the LLM serving endpoint (Live Mode of the Copy Studio).

The app authenticates as its own service principal. It needs "Can query" on the endpoint, which you grant
by adding the endpoint as an app resource (see LEARNING_GUIDE.md Step 9).
"""
from __future__ import annotations

import os

import streamlit as st
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.serving import ChatMessage, ChatMessageRole

LLM_ENDPOINT = os.getenv("LLM_ENDPOINT", "databricks-meta-llama-3-3-70b-instruct")


@st.cache_resource(show_spinner=False)
def client() -> WorkspaceClient:
    return WorkspaceClient()


def chat(prompt: str, max_tokens: int = 900, temperature: float = 0.7) -> str:
    response = client().serving_endpoints.query(
        name=LLM_ENDPOINT,
        messages=[ChatMessage(role=ChatMessageRole.USER, content=prompt)],
        max_tokens=max_tokens,
        temperature=temperature,
    )
    return response.choices[0].message.content
