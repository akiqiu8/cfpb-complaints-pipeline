"""
CFPB Consumer Complaints -> Snowflake (extract & load).

Pulls complaints from the public CFPB Consumer Complaint Database API and upserts them
into CFPB_DB.RAW.RAW_COMPLAINTS. The same code is used by the Airflow DAG and from the CLI.

How the load window is chosen (see DATA_DESIGN.md §3.3):
  * first run (RAW.LOAD_AUDIT empty)  -> CFPB_START_DATE .. today        (backfill)
  * normal daily run                   -> today - CFPB_LOOKBACK_DAYS .. today
  * after a gap / failed backfill      -> last successful window_end .. today
  * CFPB_START_DATE moved earlier      -> new CFPB_START_DATE .. today

Windows are split into calendar months. Each month is written to a stage table, MERGEd
into the raw table on complaint_id (idempotent: re-running never creates duplicates),
and recorded in RAW.LOAD_AUDIT, so a failed backfill resumes from the last good month.

CLI examples (run inside the Airflow container: `astro dev bash`):
  python include/scripts/cfpb_pipeline.py --dry-run --start 2026-11-01   # API only, no Snowflake
  python include/scripts/cfpb_pipeline.py --init-only                    # create tables only
  python include/scripts/cfpb_pipeline.py                                # automatic window
  python include/scripts/cfpb_pipeline.py --start 2026-11-01             # explicit window
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Iterator

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

log = logging.getLogger("cfpb_pipeline")

# --------------------------------------------------------------------------------------
# Constants
# --------------------------------------------------------------------------------------
API_URL = "https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/"

# The 15 fields the API returns by default (verified 2026-12-06).
FIELDS = [
    "complaint_id", "date_received", "date_sent_to_company", "product", "sub_product",
    "issue", "sub_issue", "company", "state", "zip_code", "submitted_via",
    "company_response", "company_public_response", "timely", "tags",
]

PAGE_SIZE = 10_000      # API maximum per request
FLUSH_ROWS = 100_000    # rows buffered in memory before writing to Snowflake
REQUEST_TIMEOUT = 180   # seconds; the API occasionally takes ~50s

RAW_TABLE = "RAW.RAW_COMPLAINTS"
STAGE_TABLE = "RAW_COMPLAINTS_STAGE"
AUDIT_TABLE = "RAW.LOAD_AUDIT"
SQL_DIR = Path(__file__).resolve().parent.parent / "sql"


# --------------------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------------------
def _env(name: str, default: str | None = None) -> str:
    value = os.getenv(name, default)
    if value is None or value == "":
        raise RuntimeError(f"Missing required environment variable: {name} (see .env.example)")
    return value


def pipeline_settings() -> tuple[date, int]:
    """Return (start_date, lookback_days) from environment variables."""
    start_date = date.fromisoformat(os.getenv("CFPB_START_DATE", "2026-01-01").strip())
    lookback_days = int(os.getenv("CFPB_LOOKBACK_DAYS", "30"))
    return start_date, lookback_days


def utc_today() -> date:
    return datetime.now(timezone.utc).date()


# --------------------------------------------------------------------------------------
# Window logic (pure functions -> unit-tested in tests/test_window_logic.py)
# --------------------------------------------------------------------------------------
def compute_window_start(
    first_start: date | None,
    last_end: date | None,
    today: date,
    start_date: date,
    lookback_days: int,
) -> date:
    """Decide the first date to (re)load, given what LOAD_AUDIT says was already loaded."""
    if last_end is None:                                    # nothing loaded yet -> backfill
        return start_date
    start = min(last_end, today - timedelta(days=lookback_days))
    if first_start is not None and start_date < first_start:  # START_DATE moved earlier
        start = start_date
    return max(start, start_date)                           # never load before START_DATE


def month_chunks(start: date, end: date) -> list[tuple[date, date]]:
    """Split [start, end] (inclusive) into calendar-month windows."""
    if start > end:
        return []
    chunks = []
    cursor = start
    while cursor <= end:
        next_month = (cursor.replace(day=1) + timedelta(days=32)).replace(day=1)
        chunk_end = min(end, next_month - timedelta(days=1))
        chunks.append((cursor, chunk_end))
        cursor = chunk_end + timedelta(days=1)
    return chunks


# --------------------------------------------------------------------------------------
# Extract: CFPB API
# --------------------------------------------------------------------------------------
def build_session() -> requests.Session:
    """HTTP session with automatic retries + exponential backoff on transient errors."""
    retry = Retry(
        total=5, connect=5, read=5, status=5,
        backoff_factor=2,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


def fetch_expected_total(session: requests.Session, start: date, end: date) -> int:
    """Number of complaints the API reports for [start, end] (used to validate the load)."""
    params = {"size": 0, "no_aggs": "true",
              "date_received_min": start.isoformat(), "date_received_max": end.isoformat()}
    resp = session.get(API_URL, params=params, timeout=REQUEST_TIMEOUT)
    resp.raise_for_status()
    return int(resp.json()["hits"]["total"]["value"])


def iter_complaint_pages(session: requests.Session, start: date, end: date) -> Iterator[list[dict]]:
    """
    Yield pages of complaints received in [start, end] (UTC, inclusive).

    Uses `search_after` pagination: the API rejects frm + size > 10,000, and a single day
    can have 30k+ complaints. Every value is converted to str (or None) for the VARCHAR raw table.
    """
    search_after = None
    while True:
        params = {
            "size": PAGE_SIZE, "no_aggs": "true", "sort": "created_date_desc",
            "date_received_min": start.isoformat(), "date_received_max": end.isoformat(),
        }
        if search_after:
            params["search_after"] = search_after
        resp = session.get(API_URL, params=params, timeout=REQUEST_TIMEOUT)
        resp.raise_for_status()
        hits = resp.json()["hits"]["hits"]
        if not hits:
            return
        yield [
            {f: (None if h["_source"].get(f) is None else str(h["_source"][f])) for f in FIELDS}
            for h in hits
        ]
        if len(hits) < PAGE_SIZE:
            return
        sort_values = hits[-1]["sort"]                 # e.g. [1.0, "31686174"]
        search_after = f"{sort_values[0]}_{sort_values[1]}"


# --------------------------------------------------------------------------------------
# Load: Snowflake
# --------------------------------------------------------------------------------------
def get_snowflake_connection():
    """Open a Snowflake connection using key-pair auth (same approach as the course demo)."""
    import snowflake.connector
    from cryptography.hazmat.primitives import serialization

    passphrase = os.getenv("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE") or None
    with open(_env("SNOWFLAKE_PRIVATE_KEY_PATH"), "rb") as key_file:
        private_key = serialization.load_pem_private_key(
            key_file.read(), password=passphrase.encode() if passphrase else None
        )
    private_key_der = private_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    return snowflake.connector.connect(
        account=_env("SNOWFLAKE_ACCOUNT"),
        user=_env("SNOWFLAKE_USER"),
        private_key=private_key_der,
        role=_env("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
        warehouse=_env("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
        session_parameters={"QUERY_TAG": "cfpb_pipeline", "TIMEZONE": "UTC"},
    )


def database_name() -> str:
    return _env("SNOWFLAKE_DATABASE", "CFPB_DB")


def connect_and_prepare():
    """Connect, create database/schemas/tables if needed, and set the session context."""
    conn = get_snowflake_connection()
    db = database_name()
    cur = conn.cursor()
    cur.execute(f"CREATE DATABASE IF NOT EXISTS {db}")
    cur.execute(f"USE DATABASE {db}")
    for statement in _split_sql((SQL_DIR / "create_tables.sql").read_text()):
        cur.execute(statement)
    cur.execute("USE SCHEMA RAW")
    log.info("Snowflake ready: database %s, raw tables ensured", db)
    return conn


def _split_sql(sql_text: str) -> list[str]:
    """Split a simple SQL script on ';' after removing '--' comment lines."""
    lines = [ln for ln in sql_text.splitlines() if not ln.strip().startswith("--")]
    return [s.strip() for s in "\n".join(lines).split(";") if s.strip()]


def decide_window_start(conn, today: date, start_date: date, lookback_days: int) -> date:
    cur = conn.cursor()
    cur.execute(f"SELECT MIN(window_start), MAX(window_end) FROM {AUDIT_TABLE}")
    first_start, last_end = cur.fetchone()
    start = compute_window_start(first_start, last_end, today, start_date, lookback_days)
    log.info("LOAD_AUDIT first_start=%s last_end=%s -> window start %s", first_start, last_end, start)
    return start


MERGE_SQL = f"""
MERGE INTO {RAW_TABLE} t
USING (
    SELECT * FROM RAW.{STAGE_TABLE}
    QUALIFY ROW_NUMBER() OVER (PARTITION BY complaint_id ORDER BY date_sent_to_company DESC NULLS LAST) = 1
) s
ON t.complaint_id = s.complaint_id
WHEN MATCHED THEN UPDATE SET
    date_received = s.date_received, date_sent_to_company = s.date_sent_to_company,
    product = s.product, sub_product = s.sub_product, issue = s.issue, sub_issue = s.sub_issue,
    company = s.company, state = s.state, zip_code = s.zip_code, submitted_via = s.submitted_via,
    company_response = s.company_response, company_public_response = s.company_public_response,
    timely = s.timely, tags = s.tags, _loaded_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (
    complaint_id, date_received, date_sent_to_company, product, sub_product, issue, sub_issue,
    company, state, zip_code, submitted_via, company_response, company_public_response,
    timely, tags, _loaded_at)
VALUES (
    s.complaint_id, s.date_received, s.date_sent_to_company, s.product, s.sub_product, s.issue,
    s.sub_issue, s.company, s.state, s.zip_code, s.submitted_via, s.company_response,
    s.company_public_response, s.timely, s.tags, CURRENT_TIMESTAMP())
"""


def _write_stage(conn, rows: list[dict]) -> int:
    import pandas as pd
    from snowflake.connector.pandas_tools import write_pandas

    df = pd.DataFrame(rows, columns=FIELDS)
    df.columns = [c.upper() for c in df.columns]      # match unquoted (upper-case) table columns
    ok, _, nrows, _ = write_pandas(conn, df, table_name=STAGE_TABLE, schema="RAW",
                                   database=database_name())
    if not ok:
        raise RuntimeError("write_pandas reported failure")
    return nrows


def load_window(conn, session: requests.Session, start: date, end: date, run_id: str) -> dict:
    """Extract one window from the API, stage it, MERGE it into RAW, and record it in LOAD_AUDIT."""
    expected = fetch_expected_total(session, start, end)
    log.info("Window %s..%s: API reports %s complaints", start, end, f"{expected:,}")

    cur = conn.cursor()
    cur.execute(f"TRUNCATE TABLE RAW.{STAGE_TABLE}")

    buffer: list[dict] = []
    staged = 0
    for page in iter_complaint_pages(session, start, end):
        buffer.extend(page)
        if len(buffer) >= FLUSH_ROWS:
            staged += _write_stage(conn, buffer)
            log.info("  staged %s / %s rows", f"{staged:,}", f"{expected:,}")
            buffer = []
    if buffer:
        staged += _write_stage(conn, buffer)

    cur.execute(MERGE_SQL)
    inserted, updated = cur.fetchone()[:2]
    cur.execute(
        f"INSERT INTO {AUDIT_TABLE} (run_id, window_start, window_end, expected_rows, loaded_rows) "
        "VALUES (%s, %s, %s, %s, %s)",
        (run_id, start, end, expected, staged),
    )

    # Small differences are normal: CFPB keeps publishing while we page through the window.
    if abs(staged - expected) > max(100, 0.01 * expected):
        log.warning("Row count mismatch for %s..%s: expected %s, loaded %s", start, end, expected, staged)
    log.info("Window %s..%s done: staged=%s inserted=%s updated=%s", start, end, staged, inserted, updated)
    return {"window_start": start.isoformat(), "window_end": end.isoformat(),
            "expected_rows": expected, "loaded_rows": staged,
            "inserted": inserted, "updated": updated}


# --------------------------------------------------------------------------------------
# Entry points
# --------------------------------------------------------------------------------------
def run(start: date | None = None, end: date | None = None, run_id: str | None = None) -> dict:
    """Extract & load. Without `start`, the window is chosen automatically from LOAD_AUDIT."""
    run_id = run_id or f"manual__{uuid.uuid4().hex[:8]}"
    start_date, lookback_days = pipeline_settings()
    end = end or utc_today()

    conn = connect_and_prepare()
    try:
        if start is None:
            start = decide_window_start(conn, utc_today(), start_date, lookback_days)
        chunks = month_chunks(start, end)
        log.info("Run %s: loading %s..%s in %d monthly chunk(s)", run_id, start, end, len(chunks))
        session = build_session()
        results = [load_window(conn, session, s, e, run_id) for s, e in chunks]
    finally:
        conn.close()

    summary = {
        "run_id": run_id,
        "window_start": start.isoformat(),
        "window_end": end.isoformat(),
        "chunks": len(results),
        "loaded_rows": sum(r["loaded_rows"] for r in results),
        "inserted": sum(r["inserted"] for r in results),
        "updated": sum(r["updated"] for r in results),
    }
    log.info("Run summary: %s", json.dumps(summary))
    return summary


def dry_run(start: date, end: date) -> None:
    """API-only check: print how many complaints each monthly chunk would load (no Snowflake)."""
    session = build_session()
    total = 0
    for s, e in month_chunks(start, end):
        n = fetch_expected_total(session, s, e)
        total += n
        print(f"{s} .. {e}: {n:>10,} complaints")
    first_page = next(iter_complaint_pages(session, end - timedelta(days=1), end), [])
    print(f"TOTAL: {total:,} complaints (~{total / 3000 / 60:.0f} min to extract)")
    if first_page:
        print("Sample record:", json.dumps(first_page[0], indent=2))


def main() -> None:
    parser = argparse.ArgumentParser(description="Load CFPB complaints into Snowflake.")
    parser.add_argument("--start", type=date.fromisoformat, help="first date (YYYY-MM-DD); default: automatic")
    parser.add_argument("--end", type=date.fromisoformat, help="last date (YYYY-MM-DD); default: today (UTC)")
    parser.add_argument("--init-only", action="store_true", help="only create Snowflake objects")
    parser.add_argument("--dry-run", action="store_true", help="only query the API, do not touch Snowflake")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if args.dry_run:
        dry_run(args.start or pipeline_settings()[0], args.end or utc_today())
    elif args.init_only:
        connect_and_prepare().close()
    else:
        run(start=args.start, end=args.end)


if __name__ == "__main__":
    main()
