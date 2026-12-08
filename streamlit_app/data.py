"""
Data access for the Streamlit dashboard.

Reads the dbt marts from Snowflake (CFPB_DB.ANALYTICS) with key-pair auth. The marts are small
(~50k rows in total), so they are loaded once and cached for an hour; every filter in the app is
then applied in pandas (fast, and no user input is ever placed in SQL).
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import snowflake.connector
import streamlit as st
from cryptography.hazmat.primitives import serialization

APP_DIR = Path(__file__).resolve().parent

# Complaints younger than this are still being published by CFPB (matches dbt var complete_period_days).
COMPLETE_PERIOD_DAYS = 30

QUERIES = {
    "company": """
        select month_start, company_name, is_credit_bureau, product, product_group, is_credit_reporting,
               complaints, complete_complaints, complete_timely_complaints
        from analytics.mart_company_performance
    """,
    "issue": """
        select month_start, product, product_group, is_credit_reporting, issue, complaints
        from analytics.mart_issue_monthly
    """,
    "state": """
        select month_start, state_code, state_name, population, product_group, is_credit_reporting, complaints
        from analytics.mart_state_monthly
    """,
    "daily": """
        select date_day, month_start, day_of_week_iso, day_name, product_group, is_credit_reporting, complaints
        from analytics.mart_daily_volume
    """,
    "refresh": """
        select max(loaded_at) as last_loaded_at, min(window_start) as data_from, max(window_end) as data_through
        from raw.load_audit
    """,
}


@st.cache_resource(show_spinner=False)
def get_connection():
    cfg = st.secrets["snowflake"]
    key_path = Path(cfg["private_key_path"]).expanduser()
    if not key_path.is_absolute():
        key_path = (APP_DIR / key_path).resolve()
    passphrase = cfg.get("private_key_passphrase") or None
    with open(key_path, "rb") as f:
        private_key = serialization.load_pem_private_key(
            f.read(), password=passphrase.encode() if passphrase else None
        )
    return snowflake.connector.connect(
        account=cfg["account"],
        user=cfg["user"],
        private_key=private_key.private_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        ),
        role=cfg.get("role", "ACCOUNTADMIN"),
        warehouse=cfg.get("warehouse", "COMPUTE_WH"),
        database=cfg.get("database", "CFPB_DB"),
        session_parameters={"QUERY_TAG": "cfpb_streamlit", "TIMEZONE": "UTC"},
    )


def _query(sql: str) -> pd.DataFrame:
    try:
        cur = get_connection().cursor()
        cur.execute(sql)
    except snowflake.connector.errors.Error:
        # The cached connection may have expired (e.g. app left open overnight): reconnect once.
        get_connection.clear()
        cur = get_connection().cursor()
        cur.execute(sql)
    df = cur.fetch_pandas_all()
    df.columns = [c.lower() for c in df.columns]
    return df


@st.cache_data(ttl=3600, show_spinner="Loading data from Snowflake…")
def load_data() -> dict[str, pd.DataFrame]:
    data = {name: _query(sql) for name, sql in QUERIES.items()}
    for name in ("company", "issue", "state", "daily"):
        df = data[name]
        df["month_start"] = pd.to_datetime(df["month_start"])
        for col in df.columns:
            if col in {"complaints", "complete_complaints", "complete_timely_complaints",
                       "population", "day_of_week_iso"}:
                df[col] = pd.to_numeric(df[col]).astype("int64")
    data["daily"]["date_day"] = pd.to_datetime(data["daily"]["date_day"])
    return data


def complete_cutoff(today: date | None = None) -> pd.Timestamp:
    """Complaints received before this date are considered fully published."""
    today = today or datetime.now(timezone.utc).date()
    return pd.Timestamp(today - timedelta(days=COMPLETE_PERIOD_DAYS))
