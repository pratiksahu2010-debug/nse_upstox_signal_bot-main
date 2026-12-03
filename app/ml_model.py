"""Trainable entry-quality model (numpy only, no new dependencies).

What it does
------------
Learns P(win) = P(net_R > 0) for a CALL/PUT signal from the indicator snapshot
stored with every signal (EMA 9/21, VWAP, RSI, ADX, +DI/-DI, ATR, RVOL, candle
shape, time of day). CALL and PUT are pooled by sign-adjusting the directional
features, so a PUT with price below VWAP looks like a CALL with price above it.

Safety design
-------------
* L2-regularised logistic regression fitted by IRLS (Newton) - small, stable,
  and hard to over-fit with a few hundred samples.
* Chronological, day-based validation only. Every trade closes by session end,
  so day splits cannot leak outcomes across the boundary.
* The probability threshold is chosen on out-of-fold walk-forward predictions
  from the development days. A held-out final block (never used for fitting or
  threshold choice) must then beat the unfiltered baseline, otherwise the model
  is reported as NOT ready and should not be switched on.
* The final model is refit on all days only after that test passes.
* Gate modes: off (ignored), shadow (probability logged, never blocks),
  on (blocks signals below the threshold). Default is shadow.

Underlying-price R is the target; this is research on past outcomes and is not
a guarantee of future profit.
"""
from __future__ import annotations

import math
from datetime import date, datetime, timezone
from typing import Iterable, Optional

import numpy as np

from .pnl import summarize

MODEL_VERSION = 1
FEATURE_NAMES = [
    "ema_gap_atr", "vwap_dist_atr", "ema21_slope_atr", "rsi_dir", "rsi_mom",
    "adx", "adx_rise", "di_spread", "atr_pct", "log_rvol", "chop",
    "body_frac", "close_pos_dir", "range_atr", "tod", "tod_sq",
]
REQUIRED_KEYS = ("ema9", "ema21", "vwap", "rsi", "adx", "pdi", "mdi", "atr", "close")

MIN_SAMPLES = 150
MIN_DAYS = 10
MIN_KEPT = 30
HOLDOUT_FRACTION = 0.25
THRESHOLD_GRID = [round(0.40 + 0.025 * i, 3) for i in range(11)]   # 0.40 .. 0.65
L2 = 2.0
CLOSED_EXCLUDED = {"OPEN", "TP1", "EXPIRED"}


# --------------------------------------------------------------------------- #
# Features
# --------------------------------------------------------------------------- #
def _f(snapshot: dict, key: str, default: float = 0.0) -> float:
    try:
        x = float(snapshot.get(key, default))
    except (TypeError, ValueError):
        return default
    return x if math.isfinite(x) else default


def _minutes_since_open(snapshot: dict) -> float:
    stamp = snapshot.get("bar_ts")
    try:
        ts = stamp if isinstance(stamp, datetime) else datetime.fromisoformat(str(stamp))
        return max(0.0, min(375.0, ts.hour * 60 + ts.minute - (9 * 60 + 15)))
    except (TypeError, ValueError):
        return 180.0


def side_sign(side) -> int:
    if side in (1, "1", "LONG", "long", "CALL", "call"):
        return 1
    return -1


def has_features(snapshot) -> bool:
    return isinstance(snapshot, dict) and all(
        math.isfinite(_f(snapshot, k, float("nan"))) for k in REQUIRED_KEYS) and _f(snapshot, "atr") > 0


def build_features(snapshot: dict, side) -> list:
    """Side-adjusted, scale-free feature vector (order = FEATURE_NAMES)."""
    s = side_sign(side)
    atr = _f(snapshot, "atr", 1.0) or 1.0
    close = _f(snapshot, "close")
    tod = _minutes_since_open(snapshot) / 375.0
    return [
        s * (_f(snapshot, "ema9") - _f(snapshot, "ema21")) / atr,
        s * (close - _f(snapshot, "vwap")) / atr,
        s * _f(snapshot, "ema21_slope") / atr,
        s * (_f(snapshot, "rsi", 50.0) - 50.0) / 50.0,
        s * (_f(snapshot, "rsi", 50.0) - _f(snapshot, "rsi_prev", _f(snapshot, "rsi", 50.0))) / 10.0,
        _f(snapshot, "adx") / 50.0,
        (_f(snapshot, "adx") - _f(snapshot, "adx_prev2", _f(snapshot, "adx"))) / 10.0,
        s * (_f(snapshot, "pdi") - _f(snapshot, "mdi")) / 50.0,
        min(_f(snapshot, "atr_pct"), 5.0),
        math.log1p(max(0.0, min(_f(snapshot, "rvol"), 10.0))),
        min(max(_f(snapshot, "crosses20"), 0.0), 6.0) / 6.0,
        _f(snapshot, "body_frac", 0.5),
        s * (_f(snapshot, "close_pos", 0.5) - 0.5) * 2.0,
        min(max(_f(snapshot, "range_atr"), 0.0), 4.0) / 4.0,
        tod, tod * tod,
    ]


# --------------------------------------------------------------------------- #
# Logistic regression (IRLS) and metrics
# --------------------------------------------------------------------------- #
def _sigmoid(z):
    return 1.0 / (1.0 + np.exp(-np.clip(z, -30, 30)))


def fit_logistic(X: np.ndarray, y: np.ndarray, l2: float = L2, iters: int = 40):
    """Return (mean, std, weights, bias) for standardised features."""
    mean = X.mean(axis=0)
    std = X.std(axis=0)
    std[std < 1e-9] = 1.0
    Z = np.clip((X - mean) / std, -5, 5)
    n, k = Z.shape
    A = np.hstack([Z, np.ones((n, 1))])
    w = np.zeros(k + 1)
    reg = np.eye(k + 1) * l2
    reg[-1, -1] = 0.0                                   # do not penalise the bias
    for _ in range(iters):
        p = _sigmoid(A @ w)
        grad = A.T @ (p - y) + reg @ w
        weight = np.clip(p * (1 - p), 1e-4, None)
        hess = (A * weight[:, None]).T @ A + reg
        step = np.linalg.solve(hess, grad)
        w -= step
        if np.max(np.abs(step)) < 1e-6:
            break
    return mean, std, w[:-1], float(w[-1])


def _predict_matrix(X, mean, std, w, b):
    Z = np.clip((X - mean) / std, -5, 5)
    return _sigmoid(Z @ w + b)


def auc(y: np.ndarray, p: np.ndarray) -> Optional[float]:
    pos, neg = int((y == 1).sum()), int((y == 0).sum())
    if pos == 0 or neg == 0:
        return None
    order = np.argsort(p, kind="mergesort")
    ranks = np.empty(len(p))
    sorted_p = p[order]
    i = 0
    while i < len(p):                                   # average ranks for ties
        j = i
        while j + 1 < len(p) and sorted_p[j + 1] == sorted_p[i]:
            j += 1
        ranks[order[i:j + 1]] = (i + j) / 2.0 + 1.0
        i = j + 1
    return float((ranks[y == 1].sum() - pos * (pos + 1) / 2.0) / (pos * neg))


# --------------------------------------------------------------------------- #
# Data preparation
# --------------------------------------------------------------------------- #
def _row_day(row) -> Optional[date]:
    ts = row.get("bar_ts")
    if isinstance(ts, datetime):
        return ts.date()
    if isinstance(ts, date):
        return ts
    try:
        return datetime.fromisoformat(str(ts)).date()
    except (TypeError, ValueError):
        return None


def prepare(rows: Iterable[dict]):
    """Closed, usable rows -> (days, X, y, net_r) sorted chronologically."""
    items = []
    for row in rows:
        if str(row.get("status") or "").upper() in CLOSED_EXCLUDED:
            continue
        if row.get("module") not in (None, "normal"):
            continue
        if str(row.get("user_label") or "").upper() == "SKIP":
            continue
        snap = dict(row.get("snapshot") or {})
        if "bar_ts" not in snap and row.get("bar_ts") is not None:
            snap["bar_ts"] = row["bar_ts"].isoformat() if hasattr(row["bar_ts"], "isoformat") else row["bar_ts"]
        day = _row_day(row)
        try:
            r = float(row.get("net_r"))
        except (TypeError, ValueError):
            continue
        if day is None or not math.isfinite(r) or not has_features(snap):
            continue
        items.append((str(row.get("bar_ts")), row.get("id", 0), day,
                      build_features(snap, row.get("side")), r))
    items.sort(key=lambda it: (it[0], it[1]))
    days = [it[2] for it in items]
    X = np.array([it[3] for it in items], dtype=float).reshape(len(items), len(FEATURE_NAMES))
    R = np.array([it[4] for it in items], dtype=float)
    return days, X, (R > 0).astype(float), R


def _kept_summary(R, mask):
    kept = R[mask]
    return summarize(kept.tolist()) if kept.size else {"n": 0}


def _choose_threshold(p, R):
    """Best threshold on OOF predictions: highest mean net R, enough trades kept."""
    n = len(R)
    best = None
    for t in THRESHOLD_GRID:
        mask = p >= t
        kept = int(mask.sum())
        if kept < MIN_KEPT or kept < 0.30 * n:
            continue
        mean_r = float(R[mask].mean())
        if best is None or mean_r > best[1]:
            best = (t, mean_r, kept)
    return best


# --------------------------------------------------------------------------- #
# Training
# --------------------------------------------------------------------------- #
def train(rows: Iterable[dict], now: Optional[datetime] = None) -> dict:
    """Walk-forward train. Returns {"status", "report", "model"|None}."""
    days, X, y, R = prepare(rows)
    n = len(R)
    distinct = sorted(set(days))
    base = {"samples": n, "distinct_days": len(distinct)}
    if n < MIN_SAMPLES or len(distinct) < MIN_DAYS:
        return {"status": "insufficient_data", "model": None,
                "report": {**base, "required_samples": MIN_SAMPLES, "required_days": MIN_DAYS}}

    day_arr = np.array([d.toordinal() for d in days])
    ordinals = sorted(set(day_arr.tolist()))
    hold_n = max(2, int(round(len(ordinals) * HOLDOUT_FRACTION)))
    hold_days = set(ordinals[-hold_n:])
    dev_days = ordinals[:-hold_n]
    is_hold = np.isin(day_arr, list(hold_days))
    dev_idx = np.where(~is_hold)[0]
    hold_idx = np.where(is_hold)[0]
    if len(dev_days) < 6 or len(hold_idx) < MIN_KEPT:
        return {"status": "insufficient_holdout", "model": None,
                "report": {**base, "holdout_samples": int(len(hold_idx))}}

    # Expanding-window out-of-fold predictions on development days (3 folds).
    start = max(3, int(len(dev_days) * 0.4))
    fold_days = dev_days[start:]
    chunks = [c for c in np.array_split(np.array(fold_days), 3) if len(c)]
    oof_p, oof_R = [], []
    for chunk in chunks:
        test = np.isin(day_arr, chunk)
        fit = day_arr < chunk[0]
        fit &= ~is_hold
        if fit.sum() < 60 or test.sum() < 10:
            continue
        mean, std, w, b = fit_logistic(X[fit], y[fit])
        oof_p.append(_predict_matrix(X[test], mean, std, w, b))
        oof_R.append(R[test])
    if not oof_p:
        return {"status": "insufficient_walk_forward", "model": None, "report": base}
    oof_p, oof_R = np.concatenate(oof_p), np.concatenate(oof_R)
    choice = _choose_threshold(oof_p, oof_R)
    if choice is None:
        return {"status": "no_threshold_met_sample_floor", "model": None, "report": base}
    threshold = choice[0]

    # Untouched holdout: fit on development days only, score the holdout.
    mean, std, w, b = fit_logistic(X[dev_idx], y[dev_idx])
    hp = _predict_matrix(X[hold_idx], mean, std, w, b)
    hR, hy = R[hold_idx], y[hold_idx]
    keep = hp >= threshold
    baseline, kept = summarize(hR.tolist()), _kept_summary(hR, keep)
    holdout_auc = auc(hy, hp)
    report = {
        **base, "threshold": threshold,
        "oof_mean_r_kept": round(choice[1], 4), "oof_kept": choice[2], "oof_total": int(len(oof_R)),
        "oof_baseline_mean_r": round(float(oof_R.mean()), 4),
        "holdout_days": len(hold_days), "holdout_baseline": baseline,
        "holdout_kept": kept, "holdout_auc": None if holdout_auc is None else round(holdout_auc, 3),
        "holdout_skipped_trades": int((~keep).sum()),
        "skipped_mean_r": round(float(hR[~keep].mean()), 4) if (~keep).any() else None,
    }
    ok = (kept.get("n", 0) >= MIN_KEPT
          and kept.get("expectancy_r", -9) > max(0.0, baseline.get("expectancy_r", 0.0))
          and holdout_auc is not None and holdout_auc > 0.52)
    if not ok:
        return {"status": "no_out_of_sample_improvement", "model": None, "report": report}

    mean, std, w, b = fit_logistic(X, y)                # final refit on all days
    model = {
        "version": MODEL_VERSION, "features": FEATURE_NAMES,
        "mean": mean.tolist(), "std": std.tolist(), "w": w.tolist(), "b": b,
        "threshold": threshold, "l2": L2,
        "trained_at": (now or datetime.now(timezone.utc)).isoformat(),
        "samples": n, "distinct_days": len(distinct),
        "coefficients": {name: round(float(c), 4) for name, c in zip(FEATURE_NAMES, w)},
    }
    return {"status": "model_ready", "model": model, "report": report}


# --------------------------------------------------------------------------- #
# Inference
# --------------------------------------------------------------------------- #
def model_is_valid(model) -> bool:
    try:
        k = len(FEATURE_NAMES)
        return (isinstance(model, dict) and model.get("version") == MODEL_VERSION
                and model.get("features") == FEATURE_NAMES
                and len(model["mean"]) == k and len(model["std"]) == k and len(model["w"]) == k
                and math.isfinite(float(model["b"])) and 0.0 < float(model["threshold"]) < 1.0)
    except (KeyError, TypeError, ValueError):
        return False


def predict(model: dict, snapshot: dict, side) -> Optional[float]:
    """P(win) for one signal, or None when the model/snapshot is unusable."""
    if not model_is_valid(model) or not has_features(snapshot):
        return None
    x = np.array([build_features(snapshot, side)], dtype=float)
    p = _predict_matrix(x, np.array(model["mean"]), np.array(model["std"]),
                        np.array(model["w"]), float(model["b"]))
    return float(p[0])


def gate(model: Optional[dict], snapshot: dict, side, mode: str = "shadow") -> dict:
    """Decision for one signal. Fails open: an unusable model never blocks."""
    mode = (mode or "shadow").lower()
    out = {"mode": mode, "prob": None, "threshold": None, "blocked": False}
    if mode == "off" or not model:
        return out
    p = predict(model, snapshot, side)
    if p is None:
        return out
    out.update({"prob": round(p, 4), "threshold": float(model["threshold"])})
    out["blocked"] = bool(mode == "on" and p < float(model["threshold"]))
    return out


def format_report(status: str, report: dict) -> str:
    lines = [f"<b>ML trainer:</b> {status} · {report.get('samples', 0)} samples · "
             f"{report.get('distinct_days', 0)} days"]
    if status == "insufficient_data":
        lines.append(f"Needs at least {report['required_samples']} closed signals over "
                     f"{report['required_days']} days. Use scripts/train_model.py on replayed history to bootstrap.")
        return "\n".join(lines)
    if "holdout_baseline" in report:
        b, k = report["holdout_baseline"], report["holdout_kept"]
        lines.append(f"Threshold P(win) ≥ {report['threshold']} · holdout AUC {report.get('holdout_auc')}")
        lines.append(f"Holdout baseline: {b.get('n')} trades · {b.get('win_rate_pct')}% · "
                     f"{b.get('expectancy_r')}R avg")
        lines.append(f"Holdout filtered: {k.get('n')} trades · {k.get('win_rate_pct')}% · "
                     f"{k.get('expectancy_r')}R avg")
    if status == "model_ready":
        lines.append("Passed the held-out test. Run /mlgate shadow to log, /mlgate on to block weak signals.")
    else:
        lines.append("Not activated: no reliable out-of-sample improvement yet.")
    return "\n".join(lines)
