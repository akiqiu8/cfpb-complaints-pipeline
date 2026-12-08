"""Unit tests for the load-window logic (no network / Snowflake needed)."""

from datetime import date

from include.scripts.cfpb_pipeline import compute_window_start, month_chunks

START = date(2026, 1, 1)
TODAY = date(2026, 12, 6)


def test_first_run_backfills_from_start_date():
    assert compute_window_start(None, None, TODAY, START, 30) == START


def test_daily_run_uses_lookback():
    # loaded through yesterday -> re-pull the last 30 days
    assert compute_window_start(START, date(2026, 12, 5), TODAY, START, 30) == date(2026, 11, 6)


def test_gap_or_failed_backfill_resumes_from_last_success():
    assert compute_window_start(START, date(2026, 5, 31), TODAY, START, 30) == date(2026, 5, 31)


def test_start_date_moved_earlier_triggers_history_backfill():
    first_loaded = date(2026, 11, 1)
    assert compute_window_start(first_loaded, date(2026, 12, 5), TODAY, START, 30) == START


def test_never_before_start_date():
    later_start = date(2026, 11, 20)
    assert compute_window_start(START, date(2026, 12, 5), TODAY, later_start, 30) == later_start


def test_month_chunks_split_on_month_boundaries():
    assert month_chunks(date(2026, 1, 15), date(2026, 3, 2)) == [
        (date(2026, 1, 15), date(2026, 1, 31)),
        (date(2026, 2, 1), date(2026, 2, 28)),
        (date(2026, 3, 1), date(2026, 3, 2)),
    ]


def test_month_chunks_empty_when_start_after_end():
    assert month_chunks(date(2026, 3, 2), date(2026, 3, 1)) == []
