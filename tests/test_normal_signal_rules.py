from types import SimpleNamespace

from app import mod_normal


def _features(**overrides):
    values = {
        "adx": 25.0, "ema9": 105.0, "ema21": 103.0,
        "ema21_slope": 0.5, "close": 106.0, "vwap": 104.0,
        "atr": 2.0, "rsi": 55.0, "rsi_prev": 54.0,
        "pdi": 30.0, "mdi": 15.0,
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def test_long_setup_uses_only_completed_5m_core_conditions(monkeypatch):
    monkeypatch.setattr(mod_normal, "C", SimpleNamespace(adx_min=20.0))
    assert mod_normal.setup_side(_features()) == 1
    assert mod_normal.setup_side(_features(adx=19.99)) == 0


def test_short_setup_uses_only_completed_5m_core_conditions(monkeypatch):
    monkeypatch.setattr(mod_normal, "C", SimpleNamespace(adx_min=20.0))
    f = _features(ema9=100.0, ema21=102.0, ema21_slope=-0.5,
                  close=99.0, vwap=101.0)
    assert mod_normal.setup_side(f) == -1


def test_di_is_required_for_final_confirmation_not_for_early_candidate(monkeypatch):
    monkeypatch.setattr(mod_normal, "C", SimpleNamespace(adx_min=20.0))
    f = _features(pdi=10.0, mdi=30.0)
    assert mod_normal.setup_side(f) == 1
    assert mod_normal.score_signal(f, 1) == 10
    assert mod_normal.confirmation_gate(f, 1) is False


def test_rsi_direction_is_a_score_component_not_a_cross_trigger():
    f = _features(rsi=55.0, rsi_prev=54.0)
    assert mod_normal.score_signal(f, 1) == 12
