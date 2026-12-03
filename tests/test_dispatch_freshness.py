from datetime import datetime

import pandas as pd

from app.config import IST
from app.engine import dispatch_bar_is_fresh, latest_eligible_bar


def test_dispatch_accepts_only_latest_completed_five_minute_bar():
    now = datetime(2026, 11, 23, 11, 57, 10, tzinfo=IST)
    expected = latest_eligible_bar(now)

    assert expected == pd.Timestamp("2026-11-23T11:50:00+05:30")
    assert dispatch_bar_is_fresh(expected, now)


def test_dispatch_rejects_candidate_that_became_stale_during_scan():
    scan_started = datetime(2026, 11, 23, 11, 52, 10, tzinfo=IST)
    dispatch_time = datetime(2026, 11, 23, 11, 57, 10, tzinfo=IST)
    candidate_bar = latest_eligible_bar(scan_started)

    assert candidate_bar == pd.Timestamp("2026-11-23T11:45:00+05:30")
    assert not dispatch_bar_is_fresh(candidate_bar, dispatch_time)


def test_dispatch_rejects_incomplete_or_malformed_bar_timestamp():
    now = datetime(2026, 11, 23, 11, 57, 10, tzinfo=IST)

    assert not dispatch_bar_is_fresh("not-a-timestamp", now)



def test_database_cooldown_blocks_four_completed_candles_and_allows_fifth():
    from app.engine import signal_cooldown_active

    last = pd.Timestamp("2026-11-23T10:00:00+05:30")
    assert signal_cooldown_active(last + pd.Timedelta(minutes=5), last, 4)
    assert signal_cooldown_active(last + pd.Timedelta(minutes=20), last, 4)
    assert not signal_cooldown_active(last + pd.Timedelta(minutes=25), last, 4)


def test_database_cooldown_normalizes_naive_persisted_timestamps():
    from app.engine import signal_cooldown_active

    last = "2026-11-23T10:00:00"
    current = pd.Timestamp("2026-11-23T10:20:00+05:30")
    assert signal_cooldown_active(current, last, 4)



def test_memory_store_cooldown_timestamp_is_symbol_wide_across_directions():
    from datetime import datetime
    from app.db import MemoryStore

    store = MemoryStore()
    long_ts = datetime(2026, 11, 23, 10, 0, tzinfo=IST)
    short_ts = datetime(2026, 11, 23, 10, 5, tzinfo=IST)
    store.rows.extend([
        {"module": "normal", "symbol": "RELIANCE", "side": "LONG", "bar_ts": long_ts},
        {"module": "normal", "symbol": "RELIANCE", "side": "SHORT", "bar_ts": short_ts},
        {"module": "normal", "symbol": "TCS", "side": "LONG", "bar_ts": short_ts},
    ])

    assert store.last_signal_ts("normal", "RELIANCE") == short_ts
    assert store.last_signal_ts("normal", "RELIANCE", "LONG") == long_ts
    assert store.last_signal_ts("normal", "TCS") == short_ts
