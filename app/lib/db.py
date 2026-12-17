"""Data access for the app: one SQL warehouse connection, cached, parameterised queries.

Every number the app shows comes from a Gold table through `query()`. The app never recalculates KPIs, so
what you see equals the Gold tables, and the Gold tables are proven by tests/reconcile.sql.
"""
from __future__ import annotations

import os
import re

import pandas as pd
import streamlit as st
from databricks import sql
from databricks.sdk.core import Config

CATALOG = os.getenv("CATALOG", "marketing_accel")
SCHEMA = os.getenv("SCHEMA", "marketing")
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def table(name: str) -> str:
    """Full, quoted table name. Identifiers can't be query parameters, so we validate them instead."""
    for part in (CATALOG, SCHEMA, name):
        if not _IDENTIFIER.match(part):
            raise ValueError(f"Invalid identifier: {part!r}")
    return f"`{CATALOG}`.`{SCHEMA}`.`{name}`"


@st.cache_resource(show_spinner=False)
def _connection():
    """Inside Databricks Apps, Config() picks up the app's own service-principal credentials automatically."""
    cfg = Config()
    return sql.connect(
        server_hostname=cfg.host,
        http_path=f"/sql/1.0/warehouses/{os.environ['DATABRICKS_WAREHOUSE_ID']}",
        credentials_provider=lambda: cfg.authenticate,
    )


@st.cache_data(ttl=600, show_spinner="Loading data…")
def query(statement: str, params: dict | None = None) -> pd.DataFrame:
    """Run a SELECT with named parameters (:name) and return a DataFrame. Results are cached for 10 minutes."""
    try:
        with _connection().cursor() as cursor:
            cursor.execute(statement, params or {})
            return cursor.fetchall_arrow().to_pandas()
    except Exception:
        _connection.clear()          # drop a broken/expired connection and retry once
        with _connection().cursor() as cursor:
            cursor.execute(statement, params or {})
            return cursor.fetchall_arrow().to_pandas()
