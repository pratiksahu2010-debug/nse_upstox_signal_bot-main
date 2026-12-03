"""Build a training set from historical 5-minute candles using the LIVE lifecycle.

Unlike scripts.replay_historical_5m (legacy RSI-cross trigger), this follows the
production Normal state machine: a 6/12 candidate arms, it confirms at >= 8/12
with +DI/-DI agreement within the candidate-expiry window, then the four-bar
cooldown applies. Candles come from scripts.download_historical_5m.

For every confirmed signal it writes the indicator features, the tracker
outcome (status, net R) and `quality_reject`: the reason the entry-quality
gates would have removed it (blank = passes). Signals are generated with the
quality gates OFF so one run lets you compare baseline vs gated results and
train the ML model on the full, unfiltered population.

    python -m scripts.build_training_set --input-dir research_data \
        --ticks-csv research_ticks.csv --output research_results/training_set.csv
"""
import argparse
import dataclasses
import logging
import math
import sys
from pathlib import Path

import pandas as pd

from app import mod_normal
from app.common import Ctx, SymbolInfo
from app.config import ENGINE, NORMAL
from app.engine import (_cooldown_state_after_bar, _recover_normal_state_after_gap,
                        _triggered_to_cooldown)
from app.indicators import add_indicators, compute_features
from app.pnl import summarize
from app.tracker import simulate
from scripts.replay_historical_5m import load_ohlcv, load_tick_sizes

log = logging.getLogger("build_training_set")
WINDOW = 460          # >= 5 sessions of same-slot RVOL history + indicator tail


class _GateView:
    """Config view that forces quality_gates on/off; every other value unchanged."""

    def __init__(self, cfg, quality_gates):
        self._cfg, self._qg = cfg, quality_gates

    def __getattr__(self, name):
        return self._qg if name == "quality_gates" else getattr(self._cfg, name)


def _quality_reason(features, side, real_cfg):
    """Reason the gates (forced ON, current thresholds) would reject; None = passes."""
    mod_normal.C = _GateView(real_cfg, True)
    try:
        return mod_normal.quality_gate(features, side)
    finally:
        mod_normal.C = real_cfg


def replay_symbol(symbol, frame, tick, cost_r=0.0, evaluation_from=None):
    ind = add_indicators(frame)
    info = SymbolInfo(symbol, f"RESEARCH|{symbol}", "normal", tick=tick)
    rows, state, current_day = [], None, None
    real_cfg = mod_normal.C
    for i in range(len(ind)):
        prefix = ind.iloc[max(0, i + 1 - WINDOW): i + 1]
        bar_ts = prefix.index[-1]
        if current_day != bar_ts.date():
            current_day, state = bar_ts.date(), None
        features = compute_features(prefix) if len(prefix) >= 50 else None
        if features is None:
            continue
        if state is None:                                    # live startup baseline bar
            state = {"phase": "IDLE", "side": 0, "cooldown_remaining": 0,
                     "invalidated": False, "last_bar": features.bar_ts.isoformat()}
            continue
        last_bar = pd.Timestamp(state["last_bar"])
        if features.bar_ts <= last_bar:
            continue
        state, _ = _recover_normal_state_after_gap(state, features.bar_ts - last_bar)
        phase, side = state.get("phase", "IDLE"), int(state.get("side", 0) or 0)
        signal = None

        def candidate_for(s):
            return {"side": s, "age_bars": 0, "score": int(mod_normal.score_signal(features, s))}

        def try_confirm(cand, s):
            nonlocal signal
            if cand["score"] < NORMAL.score_min or not mod_normal.confirmation_gate(features, s):
                return False
            mod_normal.C = _GateView(real_cfg, False)
            try:
                sig, _ = mod_normal.evaluate(info, prefix, features, Ctx(ignore_time=False))
            finally:
                mod_normal.C = real_cfg
            if sig is None:
                return False
            signal = sig
            return True

        def arm(s):
            cand = candidate_for(s)
            if cand["score"] < NORMAL.early_score_min:
                return {"phase": "IDLE", "side": 0}
            st = {"phase": "ARMED", "side": s, "cooldown_remaining": 0,
                  "invalidated": False, "candidate": cand}
            if try_confirm(cand, s):
                st = {"phase": "TRIGGERED", "side": s, "cooldown_remaining": 4, "invalidated": False}
            return st

        if phase == "IDLE":
            s = mod_normal.setup_side(features)
            if s:
                state.update(arm(s))
        elif phase == "ARMED":
            cur = mod_normal.setup_side(features)
            cand = state.get("candidate") or candidate_for(side)
            if cur != side:
                state.update({"phase": "IDLE", "side": 0, "candidate": None})
                if cur:
                    state.update(arm(cur))
            else:
                cand = dict(cand, age_bars=int(cand["age_bars"]) + 1,
                            score=int(mod_normal.score_signal(features, side)))
                state["candidate"] = cand
                if try_confirm(cand, side):
                    state.update({"phase": "TRIGGERED", "side": side, "cooldown_remaining": 4,
                                  "candidate": None})
                elif cand["age_bars"] >= NORMAL.candidate_expiry_bars:
                    state.update({"phase": "IDLE", "side": 0, "candidate": None})
        elif phase == "TRIGGERED":
            state = _triggered_to_cooldown(state, mod_normal.setup_side(features))
        elif phase == "COOLDOWN":
            state = _cooldown_state_after_bar(state, mod_normal.setup_side(features))
        else:
            state = {"phase": "IDLE", "side": 0, "cooldown_remaining": 0, "invalidated": False}
        state["last_bar"] = features.bar_ts.isoformat()

        if signal is not None and (evaluation_from is None or bar_ts.date() >= evaluation_from):
            status, gross = simulate(
                {"side": signal.side, "bar_ts": signal.bar_ts, "entry": signal.entry,
                 "sl": signal.sl, "tp1": signal.tp1, "tp2": signal.tp2},
                ind.loc[ind.index.date == bar_ts.date()], NORMAL.session_end)
            if gross is None:
                continue
            row = {"symbol": symbol, "side": signal.side, "bar_ts": signal.bar_ts.isoformat(),
                   "entry": signal.entry, "sl": signal.sl, "tp1": signal.tp1, "tp2": signal.tp2,
                   "score": signal.score, "status": status, "gross_r": gross,
                   "net_r": gross - cost_r,
                   "quality_reject": _quality_reason(features, 1 if signal.side == "LONG" else -1, real_cfg) or ""}
            for field in dataclasses.fields(features):
                if field.name not in ("bar_ts", "bar_end"):
                    row[field.name] = getattr(features, field.name)
            rows.append(row)
    return rows


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input-dir", required=True, type=Path)
    ap.add_argument("--output", type=Path, default=Path("research_results/training_set.csv"))
    ap.add_argument("--tick", type=float, default=0.05)
    ap.add_argument("--ticks-csv", type=Path)
    ap.add_argument("--cost-r", type=float, default=0.0, help="round-trip cost in R subtracted from every trade")
    ap.add_argument("--evaluation-from-date", type=pd.Timestamp.fromisoformat)
    args = ap.parse_args(argv)
    try:
        if not math.isfinite(args.tick) or args.tick <= 0:
            raise ValueError("--tick must be positive")
        ticks = load_tick_sizes(args.ticks_csv) if args.ticks_csv else None
        files = sorted(args.input_dir.glob("*.csv"))
        if not files:
            raise ValueError(f"no CSV files in {args.input_dir}")
        evaluation_from = args.evaluation_from_date.date() if args.evaluation_from_date else None
        rows = []
        for path in files:
            symbol = path.stem.upper()
            if ticks is not None and symbol not in ticks:
                raise ValueError(f"no tick_size for {symbol}")
            rows += replay_symbol(symbol, load_ohlcv(path), ticks[symbol] if ticks else args.tick,
                                  args.cost_r, evaluation_from)
            log.info("%s: %d signals so far", symbol, len(rows))
    except (OSError, ValueError) as exc:
        log.error("stopped: %s", exc)
        return 1
    args.output.parent.mkdir(parents=True, exist_ok=True)
    frame = pd.DataFrame(rows)
    frame.to_csv(args.output, index=False)
    log.info("saved %d signals to %s", len(frame), args.output)
    if len(frame):
        passed = frame[frame.quality_reject.fillna("") == ""]
        for label, part in (("baseline (no quality gates)", frame), ("with quality gates", passed)):
            s = summarize(part.sort_values("bar_ts").net_r.tolist())
            log.info("%s: n=%s win%%=%s expectancy=%sR PF=%s maxDD=%sR", label, s.get("n"),
                     s.get("win_rate_pct"), s.get("expectancy_r"), s.get("profit_factor"),
                     s.get("max_drawdown_r"))
        # A gate HELPS only if the trades it rejects do worse than the kept ones.
        log.info("per-gate: trades each gate would remove (lower expectancy than kept = helpful)")
        for reason, part in frame[frame.quality_reject.fillna("") != ""].groupby("quality_reject"):
            s = summarize(part.sort_values("bar_ts").net_r.tolist())
            log.info("  %-22s removed n=%-5s win%%=%-5s expectancy=%sR", reason, s["n"],
                     s["win_rate_pct"], s["expectancy_r"])
    return 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    sys.exit(main())
