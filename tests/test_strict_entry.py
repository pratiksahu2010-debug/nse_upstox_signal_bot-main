import dataclasses

import pandas as pd
import pytest

from app import mod_normal
from app.common import Ctx, SymbolInfo
from app.config import NormalCfg
from app.indicators import Features

INFO = SymbolInfo("TEST", "NSE_EQ|TEST", "normal", tick=0.05)


def _case(side=1, pullback_low=100.9, **over):
    """LONG fixture around price 100; SHORT is its mirror image around 100."""
    idx = pd.date_range("2026-11-20 10:00", periods=5, freq="5min", tz="Asia/Kolkata")
    df = pd.DataFrame({
        "open": [101.0, 101.4, 101.5, 101.2, 101.1], "high": [101.5, 101.7, 101.6, 101.4, 101.9],
        "low": [100.95, 101.3, 101.1, pullback_low, 101.05], "close": [101.4, 101.5, 101.2, 101.1, 101.8],
        "ema9": [101.0, 101.1, 101.1, 101.1, 101.3], "ema21": [100.4, 100.5, 100.6, 100.7, 100.8],
    }, index=idx)
    values = dict(
        bar_ts=idx[-1], bar_end=idx[-1] + pd.Timedelta(minutes=5),
        open=101.1, high=101.9, low=101.05, close=101.8, volume=2000.0,
        ema9=101.3, ema21=100.8, ema21_slope=0.3, vwap=100.5, rsi=62.0, rsi_prev=55.0,
        adx=28.0, adx_prev2=27.0, adx_max10=28.0, pdi=30.0, mdi=15.0, atr=1.0, atr_pct=1.0,
        rvol=1.5, crosses20=0, cross_age=None, body_frac=0.82, close_pos=0.88, range_atr=0.85,
    )
    if side < 0:
        m = lambda x: 200.0 - x
        df = pd.DataFrame({"open": m(df.open), "high": m(df.low), "low": m(df.high),
                           "close": m(df.close), "ema9": m(df.ema9), "ema21": m(df.ema21)}, index=idx)
        for key in ("open", "close", "ema9", "ema21", "vwap"):
            values[key] = m(values[key])
        values.update(high=m(101.05), low=m(101.9), ema21_slope=-0.3, rsi=38.0,
                      pdi=15.0, mdi=30.0, close_pos=0.12)
    values.update(over)
    return df, Features(**values)


@pytest.fixture(autouse=True)
def strict_cfg(monkeypatch):
    monkeypatch.setattr(mod_normal, "C", dataclasses.replace(NormalCfg(), strict=True))


@pytest.mark.parametrize("side", [1, -1])
def test_clean_pullback_resume_signals_with_swing_stop(side):
    df, f = _case(side)
    sig, why = mod_normal.evaluate(INFO, df, f, Ctx())
    assert why is None
    assert sig.trigger == "normal_strict_pullback"
    assert sig.risk == pytest.approx(1.0, abs=0.051)      # swing 0.9 + 0.1 ATR buffer
    assert side * (sig.entry - sig.sl) > 0 and side * (sig.tp2 - sig.tp1) > 0


@pytest.mark.parametrize("over,reason", [
    (dict(ema21_slope=-0.1), "s_not_full_alignment"),
    (dict(adx=21.0, adx_prev2=21.0), "s_adx_weak"),
    (dict(rvol=1.0), "s_low_volume"),
    (dict(rvol=float("nan")), "s_low_volume"),
    (dict(rsi=80.0), "q_rsi_stretched"),
    (dict(body_frac=0.2), "s_weak_trigger_candle"),
    (dict(close=102.4), "s_chasing"),
    (dict(close=101.35), "s_no_breakout"),
])
def test_false_setups_are_rejected(over, reason):
    df, f = _case(**over)
    assert mod_normal.evaluate(INFO, df, f, Ctx()) == (None, reason)


def test_wide_structure_stop_is_rejected():
    df, f = _case(pullback_low=100.4)
    assert mod_normal.evaluate(INFO, df, f, Ctx()) == (None, "s_stop_too_wide")


def test_no_pullback_is_rejected():
    df, f = _case()
    df.loc[df.index[:-1], "low"] = 101.4
    assert mod_normal.evaluate(INFO, df, f, Ctx()) == (None, "s_no_pullback")


def test_tiny_swing_is_widened_to_noise_floor():
    df, f = _case(low=101.4, open=101.45)
    df.loc[df.index[:-1], "low"] = 101.35
    df.loc[df.index[:-1], "ema9"] = 101.3
    sig, why = mod_normal.evaluate(INFO, df, f, Ctx())
    assert why is None
    assert sig.risk == pytest.approx(0.70, abs=0.051)     # floor, structure alone is 0.55
    assert sig.risk >= 0.7
