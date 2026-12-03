from types import SimpleNamespace

from app import mod_normal


def _cfg(**kw):
    base = dict(adx_min=20.0, quality_gates=True, q_rsi_long_max=76.0, q_rsi_short_min=24.0,
                q_max_vwap_atr=2.5, q_max_crosses20=3, q_min_di_spread=4.0, q_adx_fade=1.5,
                q_adx_fade_below=25.0, q_max_range_atr=2.5)
    base.update(kw)
    return SimpleNamespace(**base)


def _f(**kw):
    v = dict(close=106.0, vwap=104.0, atr=2.0, rsi=60.0, adx=28.0, adx_prev2=27.0, pdi=30.0, mdi=15.0,
             crosses20=1, range_atr=1.2, close_pos=0.8)
    v.update(kw)
    return SimpleNamespace(**v)


def test_clean_setup_passes(monkeypatch):
    monkeypatch.setattr(mod_normal, "C", _cfg())
    assert mod_normal.quality_gate(_f(), 1) is None


def test_each_gate_rejects(monkeypatch):
    monkeypatch.setattr(mod_normal, "C", _cfg())
    assert mod_normal.quality_gate(_f(rsi=80), 1) == "q_rsi_stretched"
    assert mod_normal.quality_gate(_f(rsi=20, close=98, close_pos=.2, vwap=100), -1) == "q_rsi_stretched"
    assert mod_normal.quality_gate(_f(close=112), 1) == "q_far_from_vwap"
    assert mod_normal.quality_gate(_f(crosses20=3), 1) == "q_choppy_ema"
    assert mod_normal.quality_gate(_f(pdi=20, mdi=18), 1) == "q_di_spread"
    assert mod_normal.quality_gate(_f(adx=22, adx_prev2=25), 1) == "q_adx_fading"
    assert mod_normal.quality_gate(_f(range_atr=3.0), 1) == "q_exhaustion_bar"
    assert mod_normal.quality_gate(_f(close_pos=0.3), 1) == "q_close_against_side"


def test_strong_adx_fade_is_tolerated(monkeypatch):
    monkeypatch.setattr(mod_normal, "C", _cfg())
    assert mod_normal.quality_gate(_f(adx=34, adx_prev2=36), 1) is None


def test_disabled_or_missing_attributes_never_reject(monkeypatch):
    monkeypatch.setattr(mod_normal, "C", _cfg(quality_gates=False))
    assert mod_normal.quality_gate(_f(rsi=99, crosses20=9), 1) is None
    monkeypatch.setattr(mod_normal, "C", _cfg())
    assert mod_normal.quality_gate(SimpleNamespace(), 1) is None
    monkeypatch.setattr(mod_normal, "C", SimpleNamespace(adx_min=20.0))
    assert mod_normal.quality_gate(_f(rsi=99), 1) is None
