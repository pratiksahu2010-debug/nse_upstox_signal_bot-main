from datetime import date, datetime, timedelta

import pandas as pd

from app.config import IST
from app.db import MemoryStore
from app.entry_training import (
    _evaluate_candidate, _signal_record, build_daily_report, current_report,
    observe_completed_bars, record_signal, set_enabled,
)


class Signal:
    symbol = "ABC"
    side = "LONG"
    entry = 100.0
    sl = 98.0
    tp1 = 103.0
    score = 82
    trigger = "RSI_CROSS"
    indicator_snapshot = {"adx": 25.0, "rvol": 1.4}

    def __init__(self, stamp):
        self.bar_ts = stamp


def _frame(stamp, count):
    index = [stamp + timedelta(minutes=5 * i) for i in range(count + 1)]
    rows = []
    for i in range(count + 1):
        close = 100.0 if i == 0 else 100.25 + (i * 0.05)
        rows.append({
            "open": close - 0.1, "high": close + 0.2,
            "low": close - 0.2, "close": close, "volume": 1000,
        })
    return pd.DataFrame(rows, index=index)


def test_one_day_lab_compares_only_completed_bars_after_signal(monkeypatch):
    # Keep this historical fixture inside market hours regardless of CI runner time.
    import app.entry_training as entry_training

    class _FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            value = datetime(2026, 11, 27, 10, 0, tzinfo=IST)
            return value if tz is None else value.astimezone(tz)

    monkeypatch.setattr(entry_training, "datetime", _FrozenDateTime)
    store = MemoryStore()
    set_enabled(store, True)
    stamp = datetime(2026, 11, 27, 9, 15, tzinfo=IST)
    assert record_signal(store, 7, Signal(stamp), stamp.date())

    # The first scan only has two post-signal candles: no candidate is mature.
    assert observe_completed_bars(store, stamp.date(), {"ABC": _frame(stamp, 2)}) == 0
    first = current_report(store)
    assert first["signals"] == 1
    assert first["pending_signals"] == 1
    assert first["by_delay"] == {}

    # Once eight later candles are complete, all three entry timings can be scored.
    assert observe_completed_bars(store, stamp.date(), {"ABC": _frame(stamp, 8)}) == 3
    report = current_report(store)
    assert report["completed_signals"] == 1
    assert set(report["by_delay"]) == {"0", "1", "2"}
    assert report["by_delay"]["0"]["samples"] == 1
    assert report["recommendation"]["status"] == "insufficient_one_day_samples"


def test_daily_entry_lab_never_uses_signal_candle_as_future_outcome():
    store = MemoryStore()
    set_enabled(store, True)
    stamp = datetime(2026, 11, 27, 9, 15, tzinfo=IST)
    record_signal(store, 1, Signal(stamp), stamp.date())
    frame = _frame(stamp, 0)
    observe_completed_bars(store, stamp.date(), {"ABC": frame})
    report = current_report(store)
    assert report["completed_signals"] == 0
    assert report["by_delay"] == {}


def test_one_day_lab_can_be_disabled_without_affecting_signal_storage():
    store = MemoryStore()
    set_enabled(store, False)
    stamp = datetime(2026, 11, 27, 9, 15, tzinfo=IST)
    assert not record_signal(store, 1, Signal(stamp), stamp.date())
    assert current_report(store)["status"] == "not_started"


def test_daily_report_is_research_only_and_never_proposes_live_changes():
    report = build_daily_report({
        "date": "2026-11-27", "status": "COLLECTING",
        "signals": {}, "config": {},
    })
    assert report["research_only"] is True
    assert report["live_strategy_changed"] is False
    assert report["recommendation"]["status"] == "insufficient_one_day_samples"

def test_pending_symbols_keep_tracking_until_all_shadow_cohorts_mature():
    from app.entry_training import pending_symbols

    store = MemoryStore()
    set_enabled(store, True)
    stamp = datetime(2026, 11, 27, 9, 15, tzinfo=IST)
    record_signal(store, 3, Signal(stamp), stamp.date())
    assert pending_symbols(store, stamp.date()) == {"ABC"}
    observe_completed_bars(store, stamp.date(), {"ABC": _frame(stamp, 8)})
    assert pending_symbols(store, stamp.date()) == set()

def test_training_never_reads_candles_after_completed_scan_boundary():
    store = MemoryStore()
    set_enabled(store, True)
    stamp = datetime(2026, 11, 27, 9, 15, tzinfo=IST)
    record_signal(store, 9, Signal(stamp), stamp.date())
    frame = _frame(stamp, 8)
    boundary = frame.index[3]
    assert observe_completed_bars(
        store, stamp.date(), {"ABC": frame}, through_ts=boundary
    ) == 0
    report = current_report(store)
    assert report["completed_signals"] == 0
    assert report["pending_signals"] == 1

def test_gap_through_stop_uses_adverse_open_fill():
    record = {
        "direction": 1,
        "risk_points": 2.0,
        "original_entry": 100.0,
        "target_r": 1.5,
        "bars": [
            {"ts": f"2026-11-27T09:{20 + i * 5:02d}:00+05:30",
             "open": 97.0 if i == 0 else 97.5,
             "high": 98.0, "low": 96.5, "close": 97.5}
            for i in range(6)
        ],
        "signal_bar_ts": "2026-11-27T09:15:00+05:30",
    }
    result = _evaluate_candidate(record, 0, 0.0)
    assert result["first_hit"] == "SL"
    assert result["gross_r"] == -1.5


def test_invalid_signal_direction_or_target_is_not_trained():
    stamp = datetime(2026, 11, 27, 9, 15, tzinfo=IST)

    class InvalidSide(Signal):
        side = "UNKNOWN"

    class InvalidTarget(Signal):
        tp1 = 99.0

    assert _signal_record(1, InvalidSide(stamp)) is None
    assert _signal_record(2, InvalidTarget(stamp)) is None


def test_multiday_short_cohorts_use_saved_indicator_snapshot():
    from app.entry_training import build_multiday_report

    sessions = [{
        "date": "2026-12-01",
        "signals": {
            "1": {
                "side": "SHORT",
                "indicators": {
                    "rsi": 34.0, "rvol": 0.7, "adx": 31.0,
                    "adx_prev2": 35.0, "cross_age": 12,
                },
                "results": {"0": {"net_r": -1.0, "first_hit": "SL"}},
            },
            "2": {
                "side": "LONG",
                "indicators": {"rsi": 65.0, "rvol": 1.5},
                "results": {"0": {"net_r": 1.5, "first_hit": "TP1"}},
            },
        },
    }]
    report = build_multiday_report(sessions)
    assert report["short_samples"] == 1
    assert report["by_rsi"]["30-40"]["mean_net_r"] == -1.0
    assert report["by_rvol"]["<1.0"]["sl_first"] == 1
    assert report["by_adx_slope"]["falling"]["samples"] == 1
    assert report["by_trend_age"]["4+_bars"]["samples"] == 1
    assert report["live_strategy_changed"] is False


def test_signal_record_keeps_existing_entry_quality_indicators():
    from app.entry_training import _signal_record

    stamp = datetime(2026, 11, 27, 9, 15, tzinfo=IST)
    record = _signal_record(12, Signal(stamp))
    assert record["indicators"]["adx"] == 25.0
    assert record["indicators"]["rvol"] == 1.4

    
def test_signal_record_preserves_candle_quality_features_for_research():
    from app.entry_training import _signal_record

    stamp = datetime(2026, 11, 27, 9, 15, tzinfo=IST)

    class CandleSignal(Signal):
        indicator_snapshot = {
            "rsi": 43.0,
            "body_frac": 0.62,
            "close_pos": 0.84,
            "range_atr": 1.1,
            "ema9": 101.0,
            "ema21": 100.5,
        }

    record = _signal_record(21, CandleSignal(stamp))
    assert record["indicators"]["body_frac"] == 0.62
    assert record["indicators"]["close_pos"] == 0.84
    assert record["indicators"]["range_atr"] == 1.1
    assert record["indicators"]["ema9"] == 101.0


def test_multiday_report_splits_candle_quality_by_direction_without_live_gates():
    from app.entry_training import build_multiday_report

    sessions = [{
        "date": "2026-12-02",
        "signals": {
            "1": {
                "side": "SHORT",
                "indicators": {"body_frac": 0.7, "range_atr": 1.2},
                "results": {"0": {"net_r": 1.5, "first_hit": "TP1"}},
            },
            "2": {
                "side": "SHORT",
                "indicators": {"body_frac": 0.2, "range_atr": 1.8},
                "results": {"0": {"net_r": -1.0, "first_hit": "SL"}},
            },
            "3": {
                "side": "LONG",
                "indicators": {"body_frac": 0.5, "range_atr": 0.6},
                "results": {"0": {"net_r": 0.5, "first_hit": "TIME"}},
            },
        },
    }]
    report = build_multiday_report(sessions)
    assert report["short_candle_quality"]["body_frac"][">=0.60"]["samples"] == 1
    assert report["short_candle_quality"]["body_frac"]["<0.35"]["mean_net_r"] == -1.0
    assert report["short_candle_quality"]["range_atr"][">1.50"]["sl_first"] == 1
    assert report["long_candle_quality"]["body_frac"]["0.35-0.60"]["samples"] == 1
    assert report["long_candle_quality"]["range_atr"]["<0.75"]["samples"] == 1
    assert report["live_strategy_changed"] is False
