from datetime import time
from types import SimpleNamespace

import pandas as pd

from app import mod_normal
from app.common import SymbolInfo


def _features(**overrides):
    values = dict(
        bar_ts=pd.Timestamp("2026-11-20 10:00:00+05:30"),
        bar_end=pd.Timestamp("2026-11-20 10:05:00+05:30"),
        open=100.0, high=106.0, low=99.0, close=105.0, volume=1000.0,
        ema9=104.0, ema21=102.0, ema21_slope=1.0, vwap=103.0,
        rsi=60.0, rsi_prev=59.0, adx=25.0, pdi=30.0, mdi=15.0,
        atr=2.0,
    )
    values.update(overrides)
    return SimpleNamespace(**values)


def test_six_point_core_setup_is_a_silent_candidate_not_a_signal():
    f = _features(ema21_slope=0.0, rsi=50.0, pdi=10.0, mdi=20.0)
    assert mod_normal.setup_side(f) == 1
    assert mod_normal.score_signal(f, 1) == 6
    assert not mod_normal.confirmation_gate(f, 1)


def test_eight_points_with_di_confirmation_is_signal_eligible():
    f = _features(ema21_slope=0.0, rsi=50.0, pdi=30.0, mdi=15.0)
    assert mod_normal.score_signal(f, 1) == 8
    assert mod_normal.confirmation_gate(f, 1)


def test_twelve_point_full_alignment():
    assert mod_normal.score_signal(_features(), 1) == 12


def test_short_score_is_directionally_symmetric():
    long_f = _features()
    short_f = _features(
        close=95.0, ema9=96.0, ema21=98.0, ema21_slope=-1.0,
        vwap=97.0, rsi=40.0, pdi=10.0, mdi=30.0,
    )
    assert mod_normal.score_signal(long_f, 1) == mod_normal.score_signal(short_f, -1)


def test_di_is_mandatory_even_when_other_conditions_make_score_eight_or_more():
    f = _features(pdi=10.0, mdi=30.0)
    assert mod_normal.score_signal(f, 1) == 10
    assert not mod_normal.confirmation_gate(f, 1)


def test_final_signal_does_not_wait_for_an_rsi_crossover(monkeypatch):
    monkeypatch.setattr(mod_normal, "C", SimpleNamespace(
        first_signal=time(9, 20), last_entry=time(15, 0), score_min=8,
        adx_min=20.0, sl_atr=1.2, tp1_r=1.5, tp2_r=2.0,
    ))
    f = _features(rsi=55.0, rsi_prev=54.0)
    signal, reason = mod_normal.evaluate(
        SymbolInfo("TEST", "NSE_EQ|TEST", "normal", tick=0.05),
        pd.DataFrame(), f, SimpleNamespace(ignore_time=True),
    )
    assert reason is None
    assert signal is not None
    assert signal.score == 12
    assert signal.trigger == "normal_score_6_8"


def test_score_below_eight_is_not_a_final_signal(monkeypatch):
    monkeypatch.setattr(mod_normal, "C", SimpleNamespace(
        first_signal=time(9, 20), last_entry=time(15, 0), score_min=8,
        adx_min=20.0, sl_atr=1.2, tp1_r=1.5, tp2_r=2.0,
    ))
    f = _features(ema21_slope=0.0, rsi=50.0, pdi=10.0, mdi=20.0)
    signal, reason = mod_normal.evaluate(
        SymbolInfo("TEST", "NSE_EQ|TEST", "normal", tick=0.05),
        pd.DataFrame(), f, SimpleNamespace(ignore_time=True),
    )
    assert signal is None
    assert reason == "score_min"


def test_score_breakdown_has_six_binary_two_point_conditions():
    breakdown = mod_normal.score_breakdown(_features(), 1)
    assert len(breakdown) == 6
    assert all(item["points"] in (0, 2) for item in breakdown.values())
    assert sum(item["points"] for item in breakdown.values()) == 12
