from datetime import datetime, timedelta, timezone

import numpy as np

from app import ml_model

IST = timezone(timedelta(hours=5, minutes=30))


def _rows(n_days=30, per_day=20, informative=True, seed=3):
    rng = np.random.default_rng(seed)
    rows, i = [], 0
    for d in range(n_days):
        day = datetime(2026, 9, 1, 9, 20, tzinfo=IST) + timedelta(days=d)
        for k in range(per_day):
            i += 1
            side = "LONG" if rng.random() < 0.5 else "SHORT"
            s = 1 if side == "LONG" else -1
            vd, adx = rng.uniform(0, 3), rng.uniform(20, 40)
            snap = dict(ema9=100 + s * .5, ema21=100, vwap=100 - s * vd * 2, rsi=50 + s * rng.uniform(2, 25),
                        rsi_prev=50 + s * 5, adx=adx, adx_prev2=adx, pdi=25 if s > 0 else 10,
                        mdi=10 if s > 0 else 25, atr=2.0, close=100.0, atr_pct=2.0,
                        rvol=rng.uniform(.3, 2), crosses20=int(rng.integers(0, 5)),
                        body_frac=.5, close_pos=.7 if s > 0 else .3, range_atr=1.0, ema21_slope=s * .2)
            logit = (-1.0 * (vd - 1.5) + 0.08 * (adx - 30)) if informative else 0.0
            win = rng.random() < 1 / (1 + np.exp(-logit))
            rows.append(dict(id=i, module="normal", bar_ts=day + timedelta(minutes=5 * k), side=side,
                             status="TP1_BE" if win else "SL", net_r=0.75 if win else -1.0, snapshot=snap))
    return rows


def test_side_adjustment_makes_put_mirror_call():
    call = dict(ema9=101, ema21=100, vwap=99, rsi=60, rsi_prev=55, adx=30, adx_prev2=28, pdi=30, mdi=10,
                atr=2, close=101, close_pos=.8, ema21_slope=.4)
    put = dict(ema9=99, ema21=100, vwap=101, rsi=40, rsi_prev=45, adx=30, adx_prev2=28, pdi=10, mdi=30,
               atr=2, close=99, close_pos=.2, ema21_slope=-.4)
    a, b = ml_model.build_features(call, "LONG"), ml_model.build_features(put, "SHORT")
    for name in ("ema_gap_atr", "vwap_dist_atr", "rsi_dir", "di_spread", "close_pos_dir"):
        i = ml_model.FEATURE_NAMES.index(name)
        assert abs(a[i] - b[i]) < 1e-9, name


def test_learns_real_signal_and_passes_holdout():
    result = ml_model.train(_rows())
    assert result["status"] == "model_ready"
    rep = result["report"]
    assert rep["holdout_kept"]["expectancy_r"] > rep["holdout_baseline"]["expectancy_r"]
    assert ml_model.model_is_valid(result["model"])


def test_noise_is_not_activated():
    assert ml_model.train(_rows(informative=False, seed=9))["status"] != "model_ready"


def test_small_sample_refused():
    assert ml_model.train(_rows(n_days=3))["status"] == "insufficient_data"


def test_gate_modes_and_fail_open():
    model = ml_model.train(_rows())["model"]
    row = _rows()[0]
    low = dict(row["snapshot"], vwap=100 - 1 * 2 * 3)           # stretched from VWAP -> low P(win)
    shadow = ml_model.gate(model, low, row["side"], "shadow")
    assert shadow["prob"] is not None and shadow["blocked"] is False
    assert ml_model.gate(model, row["snapshot"], row["side"], "off")["prob"] is None
    assert ml_model.gate(None, row["snapshot"], "LONG", "on")["blocked"] is False
    assert ml_model.gate(model, {}, "LONG", "on")["blocked"] is False
    model2 = dict(model, threshold=0.999)
    assert ml_model.gate(model2, row["snapshot"], row["side"], "on")["blocked"] is True


def test_closed_rows_only_and_skip_excluded():
    rows = _rows(n_days=2, per_day=3)
    rows[0]["status"] = "OPEN"
    rows[1]["user_label"] = "SKIP"
    days, X, y, R = ml_model.prepare(rows)
    assert len(R) == 4
