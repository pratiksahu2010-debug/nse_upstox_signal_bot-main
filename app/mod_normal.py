"""Normal-only NSE F&O strategy using completed 5-minute EMA 9/21, VWAP,
RSI, ADX and +DI/-DI. ATR is retained only for existing risk-level sizing.

Early candidates are persisted silently by the engine. Only confirmed 8/12
candidates can become signals; no RSI crossover wait or higher timeframe is used.
"""
import math

import pandas as pd

from .common import Ctx, Signal, SymbolInfo, round_tick
from .config import NORMAL as C
from .indicators import Features


LONG_RSI_TRIGGER = 52.0
SHORT_RSI_TRIGGER = 42.0


def _tick_round_directional(value: float, tick: float, direction: str) -> float:
    """Round a stop/target away from entry so tick rounding cannot weaken its distance."""
    if not tick or tick <= 0:
        return round(value, 2)
    units = value / tick
    if direction == "down":
        return round(math.floor(units + 1e-10) * tick, 6)
    return round(math.ceil(units - 1e-10) * tick, 6)


def setup_side(f: Features):
    """Core 6-point setup: completed 5m EMA alignment, VWAP and ADX."""
    if pd.isna(f.adx) or f.adx < C.adx_min:
        return 0
    if f.ema9 > f.ema21 and f.close > f.vwap:
        return 1
    if f.ema9 < f.ema21 and f.close < f.vwap:
        return -1
    return 0


def confirmation_gate(f: Features, side: int) -> bool:
    """DI must agree before a candidate can become a Telegram signal."""
    if side > 0:
        return float(f.pdi) > float(f.mdi)
    if side < 0:
        return float(f.mdi) > float(f.pdi)
    return False


def score_breakdown(f: Features, side: int) -> dict:
    """Six binary 5m conditions, exactly two points each (maximum 12)."""
    if side not in (-1, 1):
        raise ValueError("side must be 1 (LONG) or -1 (SHORT)")
    conditions = {
        "ema_9_21_alignment": (f.ema9 > f.ema21 if side > 0 else f.ema9 < f.ema21),
        "ema_21_slope": (f.ema21_slope > 0 if side > 0 else f.ema21_slope < 0),
        "vwap_alignment": (f.close > f.vwap if side > 0 else f.close < f.vwap),
        "rsi_direction": (f.rsi > 50 if side > 0 else f.rsi < 50),
        "adx_strength": f.adx >= C.adx_min,
        "di_direction": confirmation_gate(f, side),
    }
    return {
        name: {"passed": bool(passed), "points": 2 if passed else 0}
        for name, passed in conditions.items()
    }


def score_signal(f: Features, side: int) -> int:
    """Return the 0–12 directional score; each condition is worth 0 or 2."""
    return sum(item["points"] for item in score_breakdown(f, side).values())


def rsi_triggered(f: Features, side: int) -> bool:
    """Legacy diagnostic helper; live Normal entries no longer wait for RSI crosses."""
    if side > 0:
        return f.rsi_prev < LONG_RSI_TRIGGER <= f.rsi
    return f.rsi_prev > SHORT_RSI_TRIGGER >= f.rsi


def quality_gate(f: Features, side: int, force: bool = False):
    """Reject weak-but-score-passing setups. Returns a reject reason or None.

    Targets the usual losers of an EMA/VWAP/ADX/DI trend entry: whipsaw chop,
    an entry after the move is already stretched (RSI / VWAP distance / huge
    bar), a fading ADX, an indecisive DI spread and a bar closing against the
    trade. Every threshold is configurable; N_QUALITY_GATES=0 disables all.
    Missing attributes never reject (fail open) so older callers are unaffected.
    """
    if not force and not getattr(C, "quality_gates", False):
        return None

    def num(name, default=None):
        try:
            value = float(getattr(f, name))
        except (AttributeError, TypeError, ValueError):
            return default
        return value if math.isfinite(value) else default

    rsi, atr = num("rsi"), num("atr")
    if rsi is not None:
        if side > 0 and rsi > getattr(C, "q_rsi_long_max", 100.0):
            return "q_rsi_stretched"
        if side < 0 and rsi < getattr(C, "q_rsi_short_min", 0.0):
            return "q_rsi_stretched"
    close, vwap = num("close"), num("vwap")
    if close is not None and vwap is not None and atr and atr > 0:
        if abs(close - vwap) / atr > getattr(C, "q_max_vwap_atr", 1e9):
            return "q_far_from_vwap"
    crosses = num("crosses20")
    if crosses is not None and crosses >= getattr(C, "q_max_crosses20", 10**6):
        return "q_choppy_ema"
    pdi, mdi = num("pdi"), num("mdi")
    if pdi is not None and mdi is not None:
        if abs(pdi - mdi) < getattr(C, "q_min_di_spread", 0.0):
            return "q_di_spread"
    adx, adx_prev2 = num("adx"), num("adx_prev2")
    if adx is not None and adx_prev2 is not None:
        if (adx_prev2 - adx > getattr(C, "q_adx_fade", 1e9)
                and adx < getattr(C, "q_adx_fade_below", 0.0)):
            return "q_adx_fading"
    range_atr = num("range_atr")
    if range_atr is not None and range_atr > getattr(C, "q_max_range_atr", 1e9):
        return "q_exhaustion_bar"
    close_pos = num("close_pos")
    if close_pos is not None:
        if (side > 0 and close_pos < 0.5) or (side < 0 and close_pos > 0.5):
            return "q_close_against_side"
    return None


def strict_gate(df: pd.DataFrame, f: Features, side: int, ignore_time: bool = False):
    """Strict entry filter: trend -> pullback to EMA9 -> resumption candle.

    Returns (reject_reason, None) or (None, swing_price), where swing_price is the
    pullback low (LONG) or high (SHORT) that anchors the stop. Uses completed
    candles of the current session only and fails closed on missing data.
    """
    if not ignore_time and not C.s_first_signal <= f.bar_end.time() <= C.s_last_entry:
        return "s_time_window", None
    if score_signal(f, side) < 12:
        return "s_not_full_alignment", None
    if f.adx < C.s_adx_min:
        return "s_adx_weak", None
    reason = quality_gate(f, side, force=True)
    if reason:
        return reason, None
    if not f.rvol >= C.s_rvol_min:
        return "s_low_volume", None

    # Mirror LONG/SHORT: positive distances are always "in the trade direction".
    candle_dir = side * (f.close - f.open)
    close_strength = f.close_pos if side > 0 else 1.0 - f.close_pos
    if candle_dir <= 0 or close_strength < C.s_close_pos or f.body_frac < C.s_body_frac:
        return "s_weak_trigger_candle", None
    extension = side * (f.close - f.ema9)
    if extension <= 0:
        return "s_not_reclaimed_ema9", None
    if extension > C.s_max_ext_atr * f.atr:
        return "s_chasing", None

    session = df[df.index.date == f.bar_ts.date()]
    pullback = session.iloc[-(C.s_pullback_bars + 1):-1]
    if len(pullback) < 2:
        return "s_no_pullback", None
    near = pullback["low"] if side > 0 else pullback["high"]
    if not (side * (near - pullback["ema9"]) <= C.s_touch_atr * f.atr).any():
        return "s_no_pullback", None
    if (side * (pullback["close"] - pullback["ema21"]) < -C.s_hold_atr * f.atr).any():
        return "s_pullback_too_deep", None
    previous = session.iloc[-2]
    if side * (f.close - float(previous["high"] if side > 0 else previous["low"])) <= 0:
        return "s_no_breakout", None

    swing = (min(float(pullback["low"].min()), f.low) if side > 0
             else max(float(pullback["high"].max()), f.high))
    return None, swing


def evaluate(info: SymbolInfo, df: pd.DataFrame, f: Features, ctx: Ctx):
    """Create a Normal signal at 8/12 only when the mandatory core and DI gates pass."""
    if not C.first_signal <= f.bar_end.time() <= C.last_entry and not ctx.ignore_time:
        return None, "time_window"

    side = setup_side(f)
    if side == 0:
        return None, "ema_vwap_adx"

    score = score_signal(f, side)
    if score < C.score_min:
        return None, "score_min"
    if not confirmation_gate(f, side):
        return None, "di_direction"
    quality_reject = quality_gate(f, side)
    if quality_reject:
        return None, quality_reject

    if pd.isna(f.atr) or f.atr <= 0:
        return None, "invalid_atr"
    if (not math.isfinite(C.sl_atr) or C.sl_atr <= 0
            or not math.isfinite(C.tp1_r) or C.tp1_r <= 0
            or not math.isfinite(C.tp2_r) or C.tp2_r <= C.tp1_r):
        return None, "invalid_risk_config"

    strict = getattr(C, "strict", False)
    swing = None
    if strict:
        reason, swing = strict_gate(df, f, side, ctx.ignore_time)
        if reason:
            return None, reason

    entry = round_tick(float(f.close), info.tick)
    raw_risk = C.sl_atr * float(f.atr)
    if strict:
        structure_risk = side * (entry - swing) + C.s_sl_buffer_atr * float(f.atr)
        if not structure_risk <= C.s_sl_max_atr * float(f.atr):
            return None, "s_stop_too_wide"
        raw_risk = max(structure_risk, C.s_sl_min_atr * float(f.atr))
    if side > 0:
        sl = _tick_round_directional(entry - raw_risk, info.tick, "down")
    else:
        sl = _tick_round_directional(entry + raw_risk, info.tick, "up")

    risk = abs(entry - sl)
    if not math.isfinite(risk) or risk <= 0:
        return None, "invalid_levels"

    raw_tp1 = entry + side * C.tp1_r * risk
    raw_tp2 = entry + side * C.tp2_r * risk
    if side > 0:
        tp1 = _tick_round_directional(raw_tp1, info.tick, "up")
        tp2 = _tick_round_directional(raw_tp2, info.tick, "up")
    else:
        tp1 = _tick_round_directional(raw_tp1, info.tick, "down")
        tp2 = _tick_round_directional(raw_tp2, info.tick, "down")

    if (side > 0 and not sl < entry < tp1 < tp2) or (
            side < 0 and not sl > entry > tp1 > tp2):
        return None, "invalid_levels"

    breakdown = score_breakdown(f, side)
    reasons = [
        "Completed 5m EMA 9/21 alignment",
        "Price on the correct side of session VWAP",
        f"RSI {'above' if side > 0 else 'below'} 50"
        if breakdown["rsi_direction"]["passed"] else "RSI confirmation not scored",
        f"ADX {f.adx:.1f} (minimum {C.adx_min:.0f})",
        f"{'+DI' if side > 0 else '-DI'} leads",
        f"Normal score {score}/12 (minimum {C.score_min})",
        f"ATR {f.atr:.2f}; stop {risk / f.atr:.2f}x ATR",
    ]
    if strict:
        reasons += [
            "Pullback to EMA9 held, resumption candle broke previous "
            + ("high" if side > 0 else "low"),
            f"Volume {f.rvol:.1f}x normal",
            "Stop beyond pullback " + ("low" if side > 0 else "high"),
        ]
    return Signal(
        "normal", info.symbol, "LONG" if side > 0 else "SHORT",
        f.bar_ts, entry, sl, tp1, tp2, f.atr, score,
        "normal_strict_pullback" if strict else "normal_score_6_8", reasons, info,
    ), None
