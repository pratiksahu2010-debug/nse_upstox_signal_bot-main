from datetime import datetime, timedelta

from app.config import IST
from app.entry_training import _signal_record, build_multiday_report


class Signal:
    symbol = "ABC"
    side = "SHORT"
    entry = 99.0
    sl = 101.0
    tp1 = 96.0
    tp2 = 95.0
    score = 8
    trigger = "normal_score_6_8"
    indicator_snapshot = {
        "close": 99.0, "vwap": 100.0, "atr": 1.0,
        "rsi": 37.0, "adx": 25.0, "rvol": 1.2,
    }

    def __init__(self, stamp):
        self.bar_ts = stamp


def _record(side, rsi, close, vwap, atr, net_r):
    return {
        "side": side,
        "indicators": {
            "rsi": rsi, "close": close, "vwap": vwap, "atr": atr,
        },
        "results": {"0": {"net_r": net_r, "first_hit": "TP1" if net_r > 0 else "SL"}},
    }


def test_signal_snapshot_saves_signed_vwap_atr_distance_for_short():
    stamp = datetime(2026, 12, 2, 9, 15, tzinfo=IST)
    row = _signal_record(1, Signal(stamp))
    assert row["indicators"]["vwap_aligned"] is True
    assert row["indicators"]["vwap_distance_atr"] == 1.0
    assert row["indicators"]["rsi"] == 37.0


def test_short_vwap_atr_and_rsi_cohorts_are_separate_from_baseline():
    sessions = [{
        "date": "2026-12-01",
        "signals": {
            "1": _record("SHORT", 37.0, 99.0, 100.0, 1.0, 1.5),
            "2": _record("SHORT", 42.0, 99.0, 100.0, 1.0, -1.0),
            "3": _record("SHORT", 47.0, 99.5, 100.0, 1.0, 0.5),
            "4": _record("SHORT", 37.0, 97.0, 100.0, 1.0, -1.0),
        },
    }]
    report = build_multiday_report(sessions)
    short = report["short_entry_quality"]
    assert short["baseline_all"]["samples"] == 4
    assert short["vwap_atr_0_1_5"]["samples"] == 3
    assert short["vwap_atr_rsi_35_40"]["samples"] == 1
    assert short["vwap_atr_rsi_40_45"]["samples"] == 1
    assert short["vwap_atr_rsi_45_50"]["samples"] == 1
    assert short["vwap_atr_rsi_35_40"]["mean_net_r"] == 1.5
    assert report["live_strategy_changed"] is False


def test_long_cohorts_are_evaluated_independently():
    sessions = [{
        "date": "2026-12-01",
        "signals": {
            "1": _record("LONG", 55.0, 101.0, 100.0, 1.0, 1.0),
            "2": _record("SHORT", 37.0, 99.0, 100.0, 1.0, -1.0),
        },
    }]
    report = build_multiday_report(sessions)
    assert report["long_entry_quality"]["baseline_all"]["samples"] == 1
    assert report["long_entry_quality"]["vwap_atr_0_1_5"]["samples"] == 1
    assert report["long_entry_quality"]["vwap_atr_rsi_50_60"]["samples"] == 1
    assert report["short_entry_quality"]["vwap_atr_rsi_35_40"]["samples"] == 1


def test_promotion_gate_requires_sample_floor_win_rate_and_consistency():
    sessions = []
    for day in range(1, 21):
        signals = {}
        for n in range(5):
            signals[str(n)] = _record("SHORT", 37.0, 99.0, 100.0, 1.0,
                                      1.0 if n < 3 else -0.5)
        sessions.append({"date": f"2026-11-{day:02d}", "signals": signals})
    stats = build_multiday_report(sessions)["short_entry_quality"]["vwap_atr_rsi_35_40"]
    assert stats["samples"] == 100
    assert stats["sessions"] == 20
    assert stats["win_rate_pct"] == 60.0
    assert stats["positive_session_pct"] == 100.0
    assert stats["promotion_status"] == "eligible_for_manual_review_only"


def test_old_snapshots_without_vwap_fields_remain_in_baseline_only():
    sessions = [{
        "date": "2026-12-01",
        "signals": {
            "1": {
                "side": "SHORT", "indicators": {"rsi": 37.0},
                "results": {"0": {"net_r": 0.5, "first_hit": "TP1"}},
            },
        },
    }]
    report = build_multiday_report(sessions)
    assert report["short_entry_quality"]["baseline_all"]["samples"] == 1
    assert report["short_entry_quality"]["vwap_atr_0_1_5"]["samples"] == 0
