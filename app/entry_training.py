"""One-session shadow lab for comparing completed-candle entry timing.

This module is research-only: it never gates, delays, edits, or emits live signals.
Each candidate uses only bars that completed after its hypothetical entry.
"""
from __future__ import annotations

import logging
import threading
from datetime import date, datetime, time, timedelta
from statistics import mean, median

from .config import ENTRY_TRAINING_ENABLED, TRAINING_COST_R, IST

log = logging.getLogger("entry_training")

_STATE_KEY = "entry_timing_training_session"
_HISTORY_KEY = "entry_timing_training_history"
_MAX_HISTORY_SESSIONS = 20
_ENABLED_KEY = "entry_timing_training_enabled"
_MAX_SIGNALS = 150
_DELAY_BARS = (0, 1, 2)
_HORIZON_BARS = 6
_MIN_REPORT_SAMPLES = 5
_MIN_IMPROVEMENT_R = 0.10
_LOCK = threading.RLock()


def _state(store):
    from .telegram_polling import get_persistent_state
    return get_persistent_state(store, _STATE_KEY, None)


def _save(store, state):
    from .telegram_polling import set_persistent_state
    set_persistent_state(store, _STATE_KEY, state)


def _archive_session(store, session):
    """Keep the last ten completed research sessions; never touch live signals."""
    from .telegram_polling import get_persistent_state, set_persistent_state
    history = get_persistent_state(store, _HISTORY_KEY, []) or []
    day_key = str(session.get("date") or "")
    history = [item for item in history if str(item.get("date") or "") != day_key]
    history.append(session)
    history.sort(key=lambda item: str(item.get("date") or ""))
    set_persistent_state(store, _HISTORY_KEY, history[-_MAX_HISTORY_SESSIONS:])


def enabled(store):
    from .telegram_polling import get_persistent_state
    return bool(get_persistent_state(store, _ENABLED_KEY, ENTRY_TRAINING_ENABLED))


def set_enabled(store, value):
    from .telegram_polling import set_persistent_state
    set_persistent_state(store, _ENABLED_KEY, bool(value))
    return bool(value)


def _ensure_session(store, day: date):
    current = _state(store)
    day_key = day.isoformat()
    if current and current.get("date") == day_key:
        return current
    if current:
        current["status"] = "CLOSED"
        current["closed_at"] = datetime.now().astimezone().isoformat()
        _save(store, current)
        _archive_session(store, current)
        from .telegram_polling import set_persistent_state
        set_persistent_state(store, "entry_timing_training_previous", current)
    current = {
        "date": day_key,
        "status": "COLLECTING",
        "started_at": datetime.now().astimezone().isoformat(),
        "signals": {},
        "config": {
            "delay_bars": list(_DELAY_BARS),
            "horizon_bars": _HORIZON_BARS,
            "target_r": 1.5,
            "cost_r": float(TRAINING_COST_R),
        },
    }
    _save(store, current)
    return current


def _signal_record(signal_id: int, signal):
    entry = float(signal.entry)
    stop = float(signal.sl)
    target = float(signal.tp1)
    risk = abs(entry - stop)
    side_name = str(signal.side).upper()
    if side_name not in ("LONG", "CALL", "CE", "SHORT", "PUT", "PE"):
        return None
    side = 1 if side_name in ("LONG", "CALL", "CE") else -1
    if risk <= 0 or not all(map(lambda x: abs(x) < float("inf"), (entry, stop, target))):
        return None
    if (side > 0 and target <= entry) or (side < 0 and target >= entry):
        return None
    target_r = abs(target - entry) / risk
    indicators = {
        key: value for key, value in (getattr(signal, "indicator_snapshot", {}) or {}).items()
        if key in ("rsi", "adx", "adx_prev2", "rvol", "crosses20", "cross_age",
                   "close_pos", "body_frac", "range_atr", "ema21_slope",
                   "ema9", "ema21", "close", "vwap", "atr")
        and isinstance(value, (int, float)) and abs(float(value)) < float("inf")
    }
    close, vwap, atr = indicators.get("close"), indicators.get("vwap"), indicators.get("atr")
    if close is not None and vwap is not None and atr is not None and float(atr) > 0:
        aligned = float(close) < float(vwap) if side < 0 else float(close) > float(vwap)
        indicators["vwap_aligned"] = bool(aligned)
        indicators["vwap_distance_atr"] = (
            (float(vwap) - float(close)) / float(atr) if side < 0
            else (float(close) - float(vwap)) / float(atr)
        )
    return {
        "signal_id": int(signal_id),
        "symbol": str(signal.symbol),
        "side": "LONG" if side > 0 else "SHORT",
        "direction": side,
        "signal_bar_ts": signal.bar_ts.isoformat(),
        "original_entry": entry,
        "risk_points": risk,
        "target_r": target_r if target_r > 0 else 1.5,
        "score": int(getattr(signal, "score", 0) or 0),
        "trigger": str(getattr(signal, "trigger", "") or ""),
        "indicators": indicators,
        "bars": [],
        "results": {},
    }


def record_signals(store, signals, day: date):
    """Batch-register persisted signals after live notifications have been dispatched."""
    if not signals or not enabled(store):
        return 0
    try:
        with _LOCK:
            session = _ensure_session(store, day)
            if session.get("status") != "COLLECTING":
                return 0
            records = session.setdefault("signals", {})
            added = 0
            for signal_id, signal in signals:
                key = str(signal_id)
                if key in records or len(records) >= _MAX_SIGNALS:
                    continue
                item = _signal_record(signal_id, signal)
                if item is None:
                    continue
                records[key] = item
                added += 1
            if added:
                _save(store, session)
            return added
    except Exception:
        # Training is strictly best-effort and must never affect signal dispatch.
        log.exception("could not persist one-session entry timing records")
        return 0


def record_signal(store, signal_id: int, signal, day: date):
    """Compatibility helper for tests and one-off signal registration."""
    return bool(record_signals(store, [(signal_id, signal)], day))


def _evaluate_candidate(record, delay: int, cost_r: float):
    bars = record["bars"]
    if len(bars) < delay + _HORIZON_BARS:
        return None
    # Reject gaps rather than treating a missing candle as a five-minute bar.
    expected = datetime.fromisoformat(record["signal_bar_ts"]) + timedelta(minutes=5)
    for item in bars[:delay + _HORIZON_BARS]:
        stamp = datetime.fromisoformat(item["ts"])
        if stamp != expected:
            return None
        expected += timedelta(minutes=5)
    direction = int(record["direction"])
    risk = float(record["risk_points"])
    if delay == 0:
        entry = float(record["original_entry"])
    else:
        entry = float(bars[delay - 1]["close"])
    stop = entry - direction * risk
    target = entry + direction * risk * float(record["target_r"])
    window = bars[delay:delay + _HORIZON_BARS]
    mfe = 0.0
    mae = 0.0
    first_hit = "TIME"
    gross_r = (float(window[-1]["close"]) - entry) * direction / risk
    for bar in window:
        open_price = float(bar["open"])
        high, low = float(bar["high"]), float(bar["low"])
        favourable = (high - entry) * direction / risk if direction > 0 else (entry - low) / risk
        adverse = (entry - low) / risk if direction > 0 else (high - entry) / risk
        mfe = max(mfe, favourable)
        mae = max(mae, adverse)
        stop_hit = low <= stop if direction > 0 else high >= stop
        target_hit = high >= target if direction > 0 else low <= target
        # Conservative same-candle ambiguity: stop is assumed first.
        if stop_hit:
            # A gap through the stop fills at the worse opening price, not the stop level.
            exit_price = min(open_price, stop) if direction > 0 else max(open_price, stop)
            first_hit = "SL"
            gross_r = (exit_price - entry) * direction / risk
            break
        if target_hit:
            first_hit, gross_r = "TP1", float(record["target_r"])
            break
    return {
        "delay_bars": delay,
        "entry": round(entry, 6),
        "first_hit": first_hit,
        "gross_r": round(gross_r, 4),
        "net_r": round(gross_r - float(cost_r), 4),
        "mfe_r": round(mfe, 4),
        "mae_r": round(mae, 4),
        "bars_evaluated": len(window),
    }


def observe_completed_bars(store, day: date, frames: dict, through_ts=None):
    """Append post-signal completed 5m OHLC bars and finalize mature candidates."""
    if not enabled(store):
        return 0
    with _LOCK:
        session = _ensure_session(store, day)
        if session.get("status") != "COLLECTING":
            return 0
        records = session.get("signals") or {}
        if not records:
            return 0
        changed = 0
        dirty = False
        for record in records.values():
            if record.get("complete"):
                continue
            frame = frames.get(record.get("symbol"))
            if frame is None or getattr(frame, "empty", True):
                continue
            signal_ts = datetime.fromisoformat(record["signal_bar_ts"])
            known = {item["ts"] for item in record.get("bars", [])}
            for stamp, candle in frame.iterrows():
                try:
                    ts = stamp.isoformat()
                    if (stamp <= signal_ts or ts in known or stamp.date().isoformat() != session["date"]
                            or (through_ts is not None and stamp > through_ts)):
                        continue
                    values = {name: float(candle[name]) for name in ("open", "high", "low", "close")}
                    if not all(abs(value) < float("inf") for value in values.values()):
                        continue
                    record.setdefault("bars", []).append({"ts": ts, **values})
                    known.add(ts)
                    dirty = True
                except (TypeError, ValueError, KeyError):
                    continue
            record["bars"].sort(key=lambda item: item["ts"])
            for delay in _DELAY_BARS:
                key = str(delay)
                if key not in record.setdefault("results", {}):
                    result = _evaluate_candidate(record, delay, TRAINING_COST_R)
                    if result is not None:
                        record["results"][key] = result
                        changed += 1
            record["complete"] = all(str(delay) in record["results"] for delay in _DELAY_BARS)
        if dirty or changed:
            session["updated_at"] = datetime.now().astimezone().isoformat()
            _save(store, session)
        return changed


def build_daily_report(session):
    if not session:
        return {"status": "not_started", "date": None, "signals": 0, "by_delay": {}, "recommendation": None}
    records = list((session.get("signals") or {}).values())
    by_delay = {}
    for delay in _DELAY_BARS:
        rows = [record["results"][str(delay)] for record in records
                if str(delay) in (record.get("results") or {})]
        if rows:
            values = [float(row["net_r"]) for row in rows]
            by_delay[str(delay)] = {
                "samples": len(rows),
                "win_rate_pct": round(100 * sum(value > 0 for value in values) / len(values), 1),
                "mean_net_r": round(mean(values), 4),
                "median_net_r": round(median(values), 4),
                "mean_mfe_r": round(mean(float(row["mfe_r"]) for row in rows), 4),
                "mean_mae_r": round(mean(float(row["mae_r"]) for row in rows), 4),
                "tp1_first": sum(row["first_hit"] == "TP1" for row in rows),
                "sl_first": sum(row["first_hit"] == "SL" for row in rows),
                "time_exit": sum(row["first_hit"] == "TIME" for row in rows),
            }
    recommendation = None
    baseline = by_delay.get("0")
    alternatives = [
        (float(item["mean_net_r"]), int(delay), item)
        for delay, item in by_delay.items() if delay != "0"
        and item["samples"] >= _MIN_REPORT_SAMPLES
    ]
    if baseline and baseline["samples"] >= _MIN_REPORT_SAMPLES and alternatives:
        best_mean, best_delay, best = max(alternatives)
        if best_mean >= float(baseline["mean_net_r"]) + _MIN_IMPROVEMENT_R:
            recommendation = {
                "status": "candidate_timing_found_needs_multi_day_validation",
                "delay_bars": best_delay,
                "delay_minutes": best_delay * 5,
                "improvement_r": round(best_mean - float(baseline["mean_net_r"]), 4),
                "samples": best["samples"],
            }
        else:
            recommendation = {"status": "no_clear_one_day_improvement"}
    else:
        recommendation = {
            "status": "insufficient_one_day_samples",
            "required_per_cohort": _MIN_REPORT_SAMPLES,
        }
    return {
        "status": session.get("status", "COLLECTING"),
        "date": session.get("date"),
        "signals": len(records),
        "completed_signals": sum(bool(row.get("complete")) for row in records),
        "pending_signals": sum(not bool(row.get("complete")) for row in records),
        "by_delay": by_delay,
        "recommendation": recommendation,
        "research_only": True,
        "live_strategy_changed": False,
    }


def pending_symbols(store, day: date):
    """Symbols that still need completed bars for the current session's shadow cohorts."""
    if not enabled(store):
        return set()
    session = _state(store)
    if not session or session.get("date") != day.isoformat() or session.get("status") != "COLLECTING":
        return set()
    return {
        str(record.get("symbol"))
        for record in (session.get("signals") or {}).values()
        if record.get("symbol") and not record.get("complete")
    }



def _cohort_stats(rows):
    if not rows:
        return {
            "samples": 0, "win_rate_pct": None, "mean_net_r": None,
            "total_net_r": 0.0, "sl_first": 0, "sessions": 0,
            "positive_sessions": 0, "positive_session_pct": None,
        }
    values = [float(item["net_r"]) for item in rows]
    daily = {}
    for item in rows:
        day = str(item.get("_session_date") or "unknown")
        daily[day] = daily.get(day, 0.0) + float(item["net_r"])
    known_days = [value for day, value in daily.items() if day != "unknown"]
    positive_days = sum(value > 0 for value in known_days)
    return {
        "samples": len(values),
        "win_rate_pct": round(100 * sum(value > 0 for value in values) / len(values), 1),
        "mean_net_r": round(mean(values), 4),
        "total_net_r": round(sum(values), 4),
        "sl_first": sum(item.get("first_hit") == "SL" for item in rows),
        "sessions": len(known_days),
        "positive_sessions": positive_days,
        "positive_session_pct": round(100 * positive_days / len(known_days), 1) if known_days else None,
    }


def _promotion_status(stats):
    """Conservative research gate; never changes or proposes a live setting."""
    if stats["samples"] < 100 or stats["sessions"] < 20:
        return "collecting_more_data"
    if (stats["mean_net_r"] is None or stats["mean_net_r"] <= 0
            or stats["total_net_r"] <= 0):
        return "not_eligible_nonpositive_net_R"
    if stats["win_rate_pct"] is None or stats["win_rate_pct"] < 35.0:
        return "not_eligible_win_rate_below_35_pct"
    if stats["positive_session_pct"] is None or stats["positive_session_pct"] < 60.0:
        return "not_eligible_inconsistent_sessions"
    return "eligible_for_manual_review_only"


def build_multiday_report(sessions):
    """Compare SHORT and LONG VWAP/ATR entry cohorts over up to twenty sessions.

    All outcomes use the signal-time underlying entry and the existing conservative
    six-bar replay. They are underlying R, less configured TRAINING_COST_R; they
    are not realized option-premium returns or a promise of future profitability.
    """
    records = [
        (session, record)
        for session in (sessions or [])
        for record in (session.get("signals") or {}).values()
        if "0" in (record.get("results") or {})
    ]
    short_records = [(session, record) for session, record in records
                     if str(record.get("side", "")).upper() == "SHORT"]
    long_records = [(session, record) for session, record in records
                    if str(record.get("side", "")).upper() == "LONG"]
    groups = {"rsi": {}, "rvol": {}, "adx_slope": {}, "trend_age": {}}

    def dated_result(session, record):
        result = dict(record["results"]["0"])
        result["_session_date"] = str(session.get("date") or "")
        return result

    for session, record in short_records:
        values = record.get("indicators") or {}
        result = dated_result(session, record)
        rsi, rvol = values.get("rsi"), values.get("rvol")
        adx, adx_prev2, age = values.get("adx"), values.get("adx_prev2"), values.get("cross_age")
        if rsi is not None:
            key = "<30" if rsi < 30 else "30-40" if rsi < 40 else "40-50" if rsi < 50 else ">=50"
            groups["rsi"].setdefault(key, []).append(result)
        if rvol is not None:
            key = "<1.0" if rvol < 1.0 else ">=1.0"
            groups["rvol"].setdefault(key, []).append(result)
        if adx is not None and adx_prev2 is not None:
            key = "falling" if adx < adx_prev2 else "rising_or_flat"
            groups["adx_slope"].setdefault(key, []).append(result)
        key = "no_cross_in_lookback" if age is None else ("0-3_bars" if int(age) <= 3 else "4+_bars")
        groups["trend_age"].setdefault(key, []).append(result)

    def entry_quality_cohorts(items, side):
        cohorts = {"baseline_all": []}
        if side == "SHORT":
            cohorts.update({
                "vwap_atr_0_1_5": [],
                "vwap_atr_rsi_35_40": [],
                "vwap_atr_rsi_40_45": [],
                "vwap_atr_rsi_45_50": [],
            })
        else:
            cohorts.update({
                "vwap_atr_0_1_5": [],
                "vwap_atr_rsi_30_40": [],
                "vwap_atr_rsi_40_50": [],
                "vwap_atr_rsi_50_60": [],
                "vwap_atr_rsi_60_70": [],
                "vwap_atr_rsi_70_plus": [],
            })
        for session, record in items:
            values = record.get("indicators") or {}
            result = dated_result(session, record)
            cohorts["baseline_all"].append(result)
            distance = values.get("vwap_distance_atr")
            aligned = values.get("vwap_aligned")
            rsi = values.get("rsi")
            # Backward-compatible derivation for records that saved raw inputs
            # but predate the derived cohort fields.
            if distance is None:
                close, vwap, atr = values.get("close"), values.get("vwap"), values.get("atr")
                if close is not None and vwap is not None and atr is not None and float(atr) > 0:
                    aligned = float(close) < float(vwap) if side == "SHORT" else float(close) > float(vwap)
                    distance = ((float(vwap) - float(close)) if side == "SHORT"
                                else (float(close) - float(vwap))) / float(atr)
            in_band = bool(aligned) and distance is not None and 0 < float(distance) <= 1.5
            if not in_band:
                continue
            cohorts["vwap_atr_0_1_5"].append(result)
            if rsi is None:
                continue
            if side == "SHORT":
                band = ("35_40" if 35 <= float(rsi) < 40 else
                        "40_45" if 40 <= float(rsi) < 45 else
                        "45_50" if 45 <= float(rsi) < 50 else None)
            else:
                band = ("30_40" if 30 <= float(rsi) < 40 else
                        "40_50" if 40 <= float(rsi) < 50 else
                        "50_60" if 50 <= float(rsi) < 60 else
                        "60_70" if 60 <= float(rsi) < 70 else
                        "70_plus" if float(rsi) >= 70 else None)
            if band:
                cohorts[f"vwap_atr_rsi_{band}"].append(result)
        stats = {name: _cohort_stats(rows) for name, rows in cohorts.items()}
        for item in stats.values():
            item["promotion_status"] = _promotion_status(item)
        return stats

    short_quality = entry_quality_cohorts(short_records, "SHORT")
    long_quality = entry_quality_cohorts(long_records, "LONG")

    def candle_quality_cohorts(items):
        """Describe signal-candle body conviction and range without gating entries."""
        cohorts = {"body_frac": {}, "range_atr": {}}
        for session, record in items:
            values = record.get("indicators") or {}
            result = dated_result(session, record)
            body = values.get("body_frac")
            if body is not None:
                body = float(body)
                if 0.0 <= body <= 1.0:
                    band = "<0.35" if body < 0.35 else "0.35-0.60" if body < 0.60 else ">=0.60"
                    cohorts["body_frac"].setdefault(band, []).append(result)
            candle_range = values.get("range_atr")
            if candle_range is not None:
                candle_range = float(candle_range)
                if candle_range >= 0.0:
                    band = "<0.75" if candle_range < 0.75 else "0.75-1.50" if candle_range <= 1.50 else ">1.50"
                    cohorts["range_atr"].setdefault(band, []).append(result)
        return {
            metric: {band: _cohort_stats(rows) for band, rows in bands.items()}
            for metric, bands in cohorts.items()
        }

    return {
        "sessions": len({str(session.get("date")) for session, _ in records}),
        "short_samples": len(short_records),
        "long_samples": len(long_records),
        "by_rsi": {key: _cohort_stats(rows) for key, rows in groups["rsi"].items()},
        "by_rvol": {key: _cohort_stats(rows) for key, rows in groups["rvol"].items()},
        "by_adx_slope": {key: _cohort_stats(rows) for key, rows in groups["adx_slope"].items()},
        "by_trend_age": {key: _cohort_stats(rows) for key, rows in groups["trend_age"].items()},
        "short_entry_quality": short_quality,
        "long_entry_quality": long_quality,
        "short_candle_quality": candle_quality_cohorts(short_records),
        "long_candle_quality": candle_quality_cohorts(long_records),
        "validation_requirements": {
            "minimum_trades_per_cohort": 100,
            "minimum_sessions": 20,
            "minimum_positive_trade_rate_pct": 35.0,
            "minimum_positive_sessions_pct": 60.0,
            "require_positive_total_and_mean_net_r": True,
            "status_is_research_only": True,
        },
        "return_basis": "underlying-price R less configured TRAINING_COST_R; excludes actual option premium, brokerage, taxes and slippage unless separately reconciled",
        "research_only": True,
        "live_strategy_changed": False,
    }


def current_report(store):
    session = _state(store)
    now = datetime.now(IST)
    if session and session.get("status") == "COLLECTING":
        session_day = date.fromisoformat(session["date"])
        if session_day < now.date() or now.time() >= time(15, 36):
            session["status"] = "CLOSED"
            session["closed_at"] = now.isoformat()
            _save(store, session)
            from .telegram_polling import set_persistent_state
            set_persistent_state(store, "entry_timing_training_previous", session)
            _archive_session(store, session)
    if session is None:
        from .telegram_polling import get_persistent_state
        session = get_persistent_state(store, "entry_timing_training_previous", None)
    report = build_daily_report(session)
    from .telegram_polling import get_persistent_state
    history = get_persistent_state(store, _HISTORY_KEY, []) or []
    if session and session.get("status") == "COLLECTING":
        history = [item for item in history if item.get("date") != session.get("date")] + [session]
    elif session and all(item.get("date") != session.get("date") for item in history):
        history = history + [session]
    report["multi_day"] = build_multiday_report(history[-_MAX_HISTORY_SESSIONS:])
    return report


def format_daily_report(report):
    if report.get("status") == "not_started":
        return "One-day entry training has not started yet."
    lines = [
        f"<b>One-day entry timing lab · {report.get('date')}</b>",
        f"Signals {report.get('signals', 0)} · complete {report.get('completed_signals', 0)} · pending {report.get('pending_signals', 0)}",
    ]
    for delay, stats in sorted((report.get("by_delay") or {}).items(), key=lambda item: int(item[0])):
        lines.append(
            f"{int(delay) * 5}m delay: n={stats['samples']} · win {stats['win_rate_pct']:.1f}% "
            f"· avg net {stats['mean_net_r']:.2f}R · MFE {stats['mean_mfe_r']:.2f}R · MAE {stats['mean_mae_r']:.2f}R"
        )
    recommendation = report.get("recommendation") or {}
    lines.append(f"Result: {recommendation.get('status', 'no_result')}")
    if recommendation.get("delay_minutes") is not None:
        lines.append(f"Research candidate: wait {recommendation['delay_minutes']} minutes · improvement {recommendation['improvement_r']:.2f}R")
    multi = report.get("multi_day") or {}
    if multi.get("short_samples") or multi.get("long_samples"):
        lines.append(f"Multi-day SHORT research: {multi['short_samples']} samples across {multi['sessions']} sessions")
        for side_label, key in (("SHORT", "short_entry_quality"), ("LONG", "long_entry_quality")):
            cohorts = multi.get(key) or {}
            for name, stats in cohorts.items():
                if stats.get("samples", 0) < 1:
                    continue
                win = stats.get("win_rate_pct")
                avg = stats.get("mean_net_r")
                lines.append(
                    f"{side_label} {name}: n={stats['samples']} · win "
                    f"{win:.1f}% · avg {avg:+.2f}R · sessions {stats['sessions']} · "
                    f"{stats['promotion_status']}"
                )
        lines.append(
            "Validation gate: >=100 trades, >=20 sessions, >=35% positive trades, "
            ">=60% positive sessions and positive net R. Underlying R is not option P&L."
        )
        for label, key in (("RSI", "by_rsi"), ("RVOL", "by_rvol"),
                           ("ADX slope", "by_adx_slope"), ("Trend age", "by_trend_age")):
            cohorts = multi.get(key) or {}
            ranked = sorted(
                ((name, stats) for name, stats in cohorts.items() if stats.get("samples", 0) >= 5),
                key=lambda item: item[1].get("mean_net_r", -999),
            )
            if ranked:
                name, stats = ranked[0]
                lines.append(
                    f"SHORT {label} weakest cohort: {name} · n={stats['samples']} · "
                    f"avg {stats['mean_net_r']:+.2f}R · win {stats['win_rate_pct']:.0f}%"
                )
    lines.append("Shadow research only. No live entry, score, indicator, SL/TP or alert rule was changed.")
    return "\n".join(lines)
