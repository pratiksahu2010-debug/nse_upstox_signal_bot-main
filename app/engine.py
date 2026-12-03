"""Engine: data loading, evaluation, de-duplication, caps, alerts, tracking, diagnostics.

One `cycle(module, now)` = fetch -> indicators -> module.evaluate -> cooldown/cap/top-N
-> store (UNIQUE dedupe) -> Telegram. Every symbol that is NOT signalled is counted
under the first gate that rejected it (see /diag) so a silent bot is never a mystery.
"""
import logging
import threading
import time as _time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from typing import Callable, Optional

import numpy as np
import pandas as pd

from . import mod_normal
from .market_stream import UpstoxMarketStream
from .scanner_lease import ScannerLease
from .common import Ctx, Signal, SymbolInfo
from .config import (ENGINE, IST, NORMAL, OPTION_QUOTE, OPTION_MARKET_SNAPSHOT, OPTION_LIQUIDITY_CHECKS, OPTION_MIN_VOLUME, OPTION_MIN_OI, OPTION_MAX_SPREAD_PCT, OPTION_MAX_QUOTE_AGE_SEC, UPSTOX_STREAM_ENABLED, TRAINING_COST_R, OPTION_PREMIUM_TRACKING, OPTION_EST_ROUND_TRIP_FEE_PCT, OPTION_EST_SLIPPAGE_BPS_PER_SIDE)
from .indicators import add_indicators, compute_features
from .options import (snapshot_metrics, validate_option_liquidity, stream_quote_snapshot,
                     initial_option_tracking, update_option_tracking)
from .telegram import format_signal, send, send_batch
from .tracker import measure_excursions, measure_target_times, simulate
from .universe import Universe, build_universe, pick_option, nearby_options

log = logging.getLogger("engine")
MODULES = {"normal": (mod_normal, NORMAL)}
NEAR_MISS = {"adx_min", "di_direction", "rsi_direction", "ema_vwap"}
OHLCV = ["open", "high", "low", "close", "volume"]


def floor5(now: datetime) -> datetime:
    return now.replace(minute=now.minute - now.minute % ENGINE.candle_min, second=0, microsecond=0)


def latest_eligible_bar(now: datetime) -> datetime:
    """Latest candle start whose close plus the configured fetch delay has passed."""
    eligible_close = floor5(now - timedelta(seconds=ENGINE.fetch_delay_sec))
    return eligible_close - timedelta(minutes=ENGINE.candle_min)


def dispatch_bar_is_fresh(bar_ts, now: datetime) -> bool:
    """Only dispatch a signal if its completed 5m candle is still the latest eligible bar."""
    try:
        return pd.Timestamp(bar_ts) == pd.Timestamp(latest_eligible_bar(now))
    except (TypeError, ValueError):
        return False


def signal_cooldown_active(bar_ts, last_signal_ts, cooldown_bars: int) -> bool:
    """Return true through the Nth completed candle after the last same-side signal."""
    if not last_signal_ts or int(cooldown_bars or 0) <= 0:
        return False
    try:
        current = pd.Timestamp(bar_ts)
        previous = pd.Timestamp(last_signal_ts)
        current = current.tz_localize(IST) if current.tzinfo is None else current.tz_convert(IST)
        previous = previous.tz_localize(IST) if previous.tzinfo is None else previous.tz_convert(IST)
        return abs(current - previous) <= pd.Timedelta(
            minutes=ENGINE.candle_min * int(cooldown_bars)
        )
    except (TypeError, ValueError, OverflowError):
        # An unreadable persisted timestamp must not disable duplicate protection.
        return True


def _recover_normal_state_after_gap(state: dict, gap: pd.Timedelta) -> tuple[dict, bool]:
    """Discard stale candidates but never let a missed scan bypass alert cooldown."""
    if gap == pd.Timedelta(minutes=ENGINE.candle_min):
        return dict(state), False
    steps = max(1, int(gap.total_seconds() // (ENGINE.candle_min * 60)))
    phase = state.get("phase")
    if phase in ("TRIGGERED", "COOLDOWN"):
        # The current bar is processed below, so consume only bars missed between
        # the persisted bar and the current bar. Unknown gaps never reset cooldown.
        remaining = 4 if phase == "TRIGGERED" else int(state.get("cooldown_remaining", 0))
        remaining = max(0, remaining - max(0, steps - 1))
        return {
            "phase": "COOLDOWN",
            "side": int(state.get("side", 0) or 0),
            "cooldown_remaining": remaining,
            # We cannot infer whether the setup invalidated during missing bars.
            "invalidated": bool(state.get("invalidated", False)),
        }, True
    return {
        "phase": "IDLE",
        "side": 0,
        "cooldown_remaining": 0,
        "invalidated": False,
    }, True


def _triggered_to_cooldown(state: dict, current_side: int) -> dict:
    """Advance the persisted trigger stage on the next completed 5m candle."""
    next_state = dict(state)
    side = int(state.get("side", 0) or 0)
    invalidated = bool(state.get("invalidated", False)) or int(current_side or 0) != side
    next_state.update({
        "phase": "COOLDOWN",
        "side": side,
        "cooldown_remaining": 3,
        "invalidated": invalidated,
    })
    return next_state


def _cooldown_state_after_bar(state: dict, current_side: int) -> dict:
    """Block exactly four completed candles; the following candle can arm afresh."""
    next_state = dict(state)
    remaining = max(0, int(state.get("cooldown_remaining", 0)) - 1)
    if remaining == 0:
        next_state.update({
            "phase": "IDLE",
            "side": 0,
            "cooldown_remaining": 0,
            "invalidated": False,
        })
    else:
        next_state.update({
            "phase": "COOLDOWN",
            "side": int(state.get("side", 0) or 0),
            "cooldown_remaining": remaining,
            "invalidated": bool(state.get("invalidated", False))
                or int(current_side or 0) != int(state.get("side", 0) or 0),
        })
    return next_state


def _trigger_state_after_persist(state: dict, persisted: bool) -> dict:
    """Commit cooldown only when the signal row exists in durable storage."""
    result = dict(state)
    if not persisted:
        result.update({
            "phase": "IDLE",
            "side": 0,
            "cooldown_remaining": 0,
            "invalidated": False,
        })
        result.pop("trigger_bar", None)
    return result


def _normal_candidate(symbol: str, side: int, features, module) -> dict:
    """Build a JSON-safe candidate snapshot stored in normal_setup_state."""
    score = int(module.score_signal(features, side))
    breakdown = module.score_breakdown(features, side)
    snapshot = {
        key: (value.isoformat() if hasattr(value, "isoformat") else value)
        for key, value in vars(features).items()
    }
    snapshot.update({"score": score, "score_breakdown": breakdown})
    origin = features.bar_ts.isoformat()
    return {
        "candidate_id": f"normal:{symbol}:{side}:{origin}",
        "side": int(side),
        "origin_bar": origin,
        "age_bars": 0,
        "score": score,
        "score_breakdown": breakdown,
        "history": [snapshot],
    }


def _refresh_normal_candidate(candidate: dict, features, module) -> dict:
    """Append one completed-candle score snapshot and increment candidate age."""
    updated = dict(candidate)
    side = int(updated["side"])
    score = int(module.score_signal(features, side))
    breakdown = module.score_breakdown(features, side)
    snapshot = {
        key: (value.isoformat() if hasattr(value, "isoformat") else value)
        for key, value in vars(features).items()
    }
    snapshot.update({"score": score, "score_breakdown": breakdown})
    history = list(updated.get("history") or [])
    history.append(snapshot)
    updated.update({
        "age_bars": int(updated.get("age_bars", 0)) + 1,
        "score": score,
        "score_breakdown": breakdown,
        "history": history[-3:],
        "last_bar": features.bar_ts.isoformat(),
    })
    return updated


def _candidate_result(candidate: dict, status: str, reason: str = "") -> dict:
    """Compact durable outcome for the latest early candidate."""
    return {
        "candidate_id": candidate.get("candidate_id"),
        "side": candidate.get("side"),
        "origin_bar": candidate.get("origin_bar"),
        "last_bar": candidate.get("last_bar", candidate.get("origin_bar")),
        "age_bars": candidate.get("age_bars", 0),
        "score": candidate.get("score", 0),
        "status": status,
        "reason": reason,
        "history": list(candidate.get("history") or [])[-3:],
    }


@dataclass
class SymbolState:
    info: SymbolInfo
    hist: Optional[pd.DataFrame] = None
    warm_day: Optional[date] = None
    disabled: str = ""
    err: str = ""
    warm_retry_at: Optional[datetime] = None
    # Per-symbol lifecycle is persisted in the store so Render restarts do not reset it.
    normal_state: dict = field(default_factory=dict)
    normal_state_loaded: bool = False


class Engine:
    def __init__(self, client, store, notify: Callable = send,
                 universe_builder: Callable = build_universe):
        self.client, self.store, self.notify = client, store, notify
        self.builder = universe_builder
        self.uni: Optional[Universe] = None
        self.universe_retry_at: Optional[datetime] = None
        self.states: dict = {}                      # (module, symbol) -> SymbolState
        self.diag: dict = {}
        self.closed_days: set = set()               # (segment, date) flagged as holiday
        self.prewarmed: set = set()
        self.last_heartbeat: dict = {}
        self.eod_sent: set = set()
        self.lock = threading.Lock()                # one cycle at a time (scheduler vs /force)
        self.scanner_lease = ScannerLease(store)  # cross-instance protection during rolling deploys
        self.scanner_lease_standby = False
        self.started = datetime.now(IST)
        self.last_error = ""
        self.last_cycle_started_at = None
        self.last_cycle_completed_at = None
        self.last_successful_cycle_at = None
        self.last_cycle_error = ""
        self.last_cycle_result = {}
        self.last_cycle_busy_count = 0
        self.last_outbox_retry_at = None
        self.paused = False
        self.market_stream = None
        self._stream_keys = []
        self._stream_keys_dirty = False
        self.auth_alerted_at = None

    # ------------------------------------------------------------------ ML gate
    def _ml_decision(self, snapshot: dict, side: str) -> dict:
        """Entry-quality probability. Fails open: any problem means 'not blocked'."""
        try:
            from . import ml_model
            from .config import ML_GATE_MODE, ML_MODEL_PATH
            cache = getattr(self, "_ml_cache", None)
            now_m = _time.monotonic()
            if cache is None or now_m - cache[0] > 300:
                import json as _json
                from .telegram_polling import get_persistent_state
                model = get_persistent_state(self.store, "ml_model", None)
                if not ml_model.model_is_valid(model):
                    model = None
                    try:
                        with open(ML_MODEL_PATH, encoding="utf-8") as fh:
                            candidate = _json.load(fh)
                        model = candidate if ml_model.model_is_valid(candidate) else None
                    except (OSError, ValueError):
                        model = None
                mode = get_persistent_state(self.store, "ml_gate_mode", None) or ML_GATE_MODE
                cache = self._ml_cache = (now_m, model, str(mode).lower())
            return ml_model.gate(cache[1], snapshot, side, cache[2])
        except Exception:
            log.exception("ML gate evaluation failed; signal allowed")
            return {"mode": "error", "prob": None, "blocked": False}

    # ------------------------------------------------------------------ universe
    def ensure_universe(self, now: datetime):
        today = now.strftime("%Y-%m-%d")
        if self.universe_retry_at is not None and now < self.universe_retry_at:
            return
        if self.uni and self.uni.built_on == today and getattr(self.uni, "ready", True):
            return
        if self.uni and now.time() < time(7, 30):
            return
        try:
            uni = self.builder(now)
        except Exception as e:
            self.universe_retry_at = now + timedelta(minutes=5)
            self.last_error = f"universe: {e}"
            log.error("universe build failed; retry scheduled: %s", e)
            if self.uni is None:
                raise
            return
        self.uni = uni
        self.universe_retry_at = (
            None if getattr(uni, "ready", True) else now + timedelta(minutes=5)
        )
        # One V3 feed for the fixed underlying universe; selected option contracts
        # are added lazily when qualified signals resolve their option instrument.
        underlying_keys = [item.key for item in uni.normal if item.key]
        self._stream_keys = list(dict.fromkeys(underlying_keys))
        self._stream_keys_dirty = False
        if not getattr(uni, "ready", True) or not UPSTOX_STREAM_ENABLED or not getattr(self.client, "_token", ""):
            if self.market_stream is not None:
                self.market_stream.stop()
                self.market_stream = None
        else:
            try:
                if self.market_stream is None:
                    self.market_stream = UpstoxMarketStream(self.client)
                    self.market_stream.start(self._stream_keys)
                else:
                    self.market_stream.set_keys(self._stream_keys)
            except Exception:
                log.exception("could not start/update Upstox V3 market stream")
        # Rebuild the complete single universe once per trading day.
        self.states = {}
        for info in uni.normal:
            self.states[("normal", info.symbol)] = SymbolState(info)
        try:
            persisted = self.store.load_normal_states(now.date())
            for info in uni.normal:
                st = self.states[("normal", info.symbol)]
                st.normal_state = persisted.get(info.symbol, {})
                st.normal_state_loaded = info.symbol in persisted
        except Exception:
            log.exception("could not restore Normal setup state; startup will baseline symbols fail-closed")
            for (module, _), st in self.states.items():
                if module == "normal": st.normal_state = {}; st.normal_state_loaded = False
        try:
            self.store.expire_old(now.date())
        except Exception as e:
            log.warning("expire_old failed: %s", e)
        stock_count = sum(not x.is_index for x in uni.normal)
        index_count = sum(x.is_index for x in uni.normal)
        if getattr(uni, "ready", True):
            log.info("universe ready: stocks=%d indices=%d", stock_count, index_count)
        else:
            log.error(
                "universe incomplete: configured=%d validated=%d stocks=%d indices=%d errors=%s dropped=%s",
                len(getattr(uni, "configured_symbols", [])), len(uni.normal),
                stock_count, index_count, getattr(uni, "validation_errors", []),
                getattr(uni, "dropped", {}),
            )

    def _mod_states(self, module: str) -> list:
        return [st for (m, _), st in self.states.items() if m == module and not st.disabled]

    # ------------------------------------------------------------------ data
    def _warm(self, st: SymbolState, now: datetime, module: str):
        to_d = now.date() - timedelta(days=1)
        from_d = now.date() - timedelta(days=14)
        try:
            h = self.client.historical(st.info.key, from_d, to_d)
        except Exception:
            st.warm_retry_at = now + timedelta(minutes=5)
            raise
        h = h[OHLCV] if len(h) else pd.DataFrame(columns=OHLCV)
        if len(h):
            days = sorted(set(h.index.date))[-ENGINE.warm_sessions:]
            h = h[np.isin(h.index.date, days)]
        if not len(h):
            # An empty response can be transient. Do not mark this symbol warmed
            # for the day; retry with a per-symbol backoff on a later scan.
            st.hist = pd.DataFrame(columns=OHLCV)
            st.warm_retry_at = now + timedelta(minutes=5)
            st.err = "historical returned no bars; retry scheduled"
            return
        st.hist, st.warm_day = h, now.date()
        st.warm_retry_at = None
        st.err = ""

    def _load(self, st: SymbolState, now: datetime, module: str) -> Optional[pd.DataFrame]:
        if (st.warm_day != now.date()
                and (st.warm_retry_at is None or now >= st.warm_retry_at)):
            try:
                self._warm(st, now, module)
            except Exception as e:
                # A historical warm-up outage must not suppress today's
                # intraday request, except when the credential itself is
                # rejected. In that case every symbol shares the same failed
                # auth state: stop immediately instead of issuing a second
                # request per symbol with the same invalid token.
                st.err = str(e)[:160]
                if getattr(self.client, "auth_failed", False):
                    raise
                budget = getattr(self.client, "budget", None)
                if budget is not None and getattr(budget, "is_deferred", lambda: False)():
                    # A 429 is account-wide: do not fall through to another
                    # endpoint for this symbol while the global circuit is open.
                    raise
                log.warning(
                    "historical warm-up failed for %s; trying intraday-only data: %s: %s",
                    st.info.symbol, type(e).__name__, str(e)[:160],
                )
        if st.disabled:
            return None
        if getattr(self.client, "auth_failed", False):
            raise RuntimeError("Upstox authentication failed; intraday fetch skipped")
        intr = self.client.intraday(st.info.key)
        if len(intr):
            intr = intr[OHLCV]
            intr = intr[intr.index <= latest_eligible_bar(now)]   # closed bars after fetch delay
        warm_history = st.hist if st.warm_day == now.date() else None
        parts = [p for p in (warm_history, intr) if p is not None and len(p)]
        if not parts:
            return pd.DataFrame(columns=OHLCV)
        df = pd.concat(parts)
        df = df[~df.index.duplicated(keep="last")].sort_index()
        return df.tail(ENGINE.max_bars_kept)

    def prewarm(self, now: datetime, segment: str):
        key = (segment, now.date())
        if key in self.prewarmed or not self.uni:
            return
        self.prewarmed.add(key)
        mods = ("normal",) if segment == "nse" else ()
        states = [(m, st) for m in mods for st in self._mod_states(m)]
        log.info("prewarm %s: %d symbols", segment, len(states))

        def go(item):
            m, st = item
            try:
                if (st.warm_day != now.date()
                        and (st.warm_retry_at is None or now >= st.warm_retry_at)):
                    self._warm(st, now, m)
            except Exception as e:
                st.err = str(e)[:120]
                st.warm_retry_at = now + timedelta(minutes=5)
        with ThreadPoolExecutor(ENGINE.workers) as ex:
            list(ex.map(go, states))

    def _load_many(self, module: str, states: list, now: datetime, force: bool) -> dict:
        expected = latest_eligible_bar(now)
        out: dict = {}
        pending = states
        # Reuse one bounded worker pool for retry passes. This preserves each
        # worker's thread-local requests.Session/keep-alive connections instead
        # of tearing down and recreating up to 24 HTTP sessions on every retry.
        with ThreadPoolExecutor(max_workers=ENGINE.workers) as ex:
            for attempt in range(1 + ENGINE.retry_passes):
                retry = []
                retry_details = []
                pass_started = _time.monotonic()
                futs = {ex.submit(self._load, st, now, module): st for st in pending}
                for fu in as_completed(futs):
                    st = futs[fu]
                    symbol = st.info.symbol
                    try:
                        df = fu.result()
                        st.err = ""
                    except Exception as e:
                        st.err = str(e)[:120]
                        retry.append(st)
                        retry_details.append(f"{symbol}:error:{type(e).__name__}:{str(e)[:100]}")
                        continue
                    if df is None:
                        continue
                    out[symbol] = df
                    if len(df) == 0:
                        retry.append(st)
                        retry_details.append(f"{symbol}:empty")
                    elif df.index[-1] < expected:
                        # Retry only a one-candle publication lag. A symbol still
                        # returning a prior-session candle cannot become current
                        # after a 2-second refresh; repeating that request wastes
                        # the shared Upstox budget and delays the whole scan.
                        stale_age = expected - df.index[-1]
                        if stale_age <= pd.Timedelta(minutes=ENGINE.candle_min):
                            retry.append(st)
                            retry_details.append(f"{symbol}:stale:{df.index[-1].isoformat()}")
                budget = getattr(self.client, "budget", None)
                rate_limited = budget is not None and getattr(budget, "is_deferred", lambda: False)()
                if rate_limited:
                    log.warning(
                        "Upstox rate-limit circuit open; aborting scan retry pass pending=%d",
                        len(retry),
                    )
                if not retry or getattr(self.client, "auth_failed", False) or rate_limited:
                    break
                all_empty = all((out.get(s.info.symbol) is None or len(out[s.info.symbol]) == 0) for s in retry)
                if all_empty and len(retry) >= 0.8 * max(1, len(states)):
                    break     # holiday / outage: do not hammer the API
                details = ",".join(retry_details[:10])
                if len(retry_details) > 10:
                    details += f",+{len(retry_details) - 10} more"
                log.warning(
                    "candle fetch retry pass=%d/%d pending=%d elapsed_seconds=%.2f pending_details=%s",
                    attempt + 1, 1 + ENGINE.retry_passes, len(retry),
                    _time.monotonic() - pass_started, details or "unknown",
                )
                pending = retry
                # A single short refresh is enough to catch provider publication
                # lag. Repeating the entire 150-symbol request set multiple times
                # can exceed the 5-minute candle window and make every candidate
                # stale before dispatch. Transport retries are already bounded
                # inside UpstoxClient._get().
                if attempt < ENGINE.retry_passes:
                    _time.sleep(2.0)
        return out

    # ------------------------------------------------------------------ cycle
    def cycle(self, module: str, now: datetime, force: bool = False) -> dict:
        cycle_started = _time.monotonic()
        mod, cfg = MODULES[module]
        day = now.date()
        seg = "nse"
        d = {"module": module, "at": now.strftime("%H:%M:%S"), "symbols": 0, "loaded": 0, "signals": 0,
             "scope": "", "rejects": Counter(), "near_miss": [], "errors": [], "forced": force,
             "fetch_seconds": 0.0, "evaluate_seconds": 0.0, "dispatch_seconds": 0.0,
             "duration_seconds": 0.0}
        self.diag[module] = d
        if self.uni is not None and not getattr(self.uni, "ready", True):
            d["scope"] = "universe_incomplete"
            d["symbols"] = len(getattr(self.uni, "configured_symbols", []))
            d["loaded"] = len(self.uni.normal)
            d["rejects"]["universe_incomplete"] = 1
            d["errors"] = list(getattr(self.uni, "validation_errors", []))[:10]
            return d
        if (seg, day) in self.closed_days and not force:
            d["scope"] = "market_closed_today"
            return d
        t_close = floor5(now).time()
        full = force or (cfg.first_signal <= t_close <= cfg.last_entry)
        states = self._mod_states(module)
        training_symbols = set()
        training_only_symbols = set()
        open_rows: dict = {}
        for r in self.store.open_signals(day, module):
            open_rows.setdefault(r["symbol"], []).append(r)
        if not full:
            if module == "normal":
                try:
                    from .entry_training import pending_symbols
                    training_symbols = pending_symbols(self.store, day)
                except Exception:
                    log.exception("could not read pending entry-training symbols; live tracking continues")
            active_setup_symbols = {
                s.info.symbol for s in states
                if s.normal_state.get("phase", "IDLE") != "IDLE"
            }
            training_only_symbols = training_symbols - set(open_rows) - active_setup_symbols
            states = [
                s for s in states
                if s.info.symbol in open_rows
                or s.info.symbol in active_setup_symbols
                or s.info.symbol in training_symbols
            ]
            if not states:
                d["scope"] = "idle"
                return d
        training_only_symbols &= {s.info.symbol for s in states}
        strategy_states = [s for s in states if s.info.symbol not in training_only_symbols]
        d["scope"] = "full" if full else ("tracking" if strategy_states else "idle")
        d["symbols"] = len(strategy_states)
        d["entry_training_symbols"] = len(training_only_symbols)

        expected = latest_eligible_bar(now)
        fetch_started = _time.monotonic()
        try:
            self._api_diag_before_cycle = self.client.diagnostics()
            self._api_budget_before_cycle = self.client.budget.usage() if hasattr(self.client, "budget") else {}
        except Exception:
            self._api_diag_before_cycle = {}
            self._api_budget_before_cycle = {}
        data = self._load_many(module, states, now, force)
        d["fetch_seconds"] = round(_time.monotonic() - fetch_started, 3)
        strategy_data = {
            symbol: frame for symbol, frame in data.items()
            if symbol not in training_only_symbols
        }
        training_data = {
            symbol: frame for symbol, frame in data.items()
            if symbol in training_only_symbols
        }
        d["loaded"] = sum(1 for v in strategy_data.values() if v is not None and len(v))
        # Fresh means the dataframe ends on the exact latest completed 5m bar.
        d["fresh"] = sum(1 for v in strategy_data.values() if v is not None and len(v) and v.index[-1] == expected)
        d["stale_count"] = sum(
            1 for v in strategy_data.values()
            if v is not None and len(v) and isinstance(v.index, pd.DatetimeIndex)
            and v.index[-1] < expected
        )
        d["stale_symbols"] = [
            f"{symbol}:{frame.index[-1].isoformat()}"
            for symbol, frame in strategy_data.items()
            if frame is not None and len(frame)
            and isinstance(frame.index, pd.DatetimeIndex)
            and frame.index[-1] < expected
        ][:10]
        d["entry_training_loaded"] = sum(1 for v in training_data.values() if v is not None and len(v))
        d["entry_training_fresh"] = sum(1 for v in training_data.values() if v is not None and len(v) and v.index[-1] == expected)
        d["errors"] = [f"{s.info.symbol}: {s.err}" for s in strategy_states if s.err][:5]
        # Provider timing and pacing diagnostics help separate broker latency
        # from local rate-limit waiting without changing request limits.
        try:
            api_after = self.client.diagnostics()
            api_before = getattr(self, "_api_diag_before_cycle", {}) or {}
            d["api_requests"] = max(0, int(api_after.get("request_count", 0)) - int(api_before.get("request_count", 0)))
            d["api_failures"] = max(0, int(api_after.get("failure_count", 0)) - int(api_before.get("failure_count", 0)))
            latency_after = api_after.get("latency", {}) or {}
            latency_before = api_before.get("latency", {}) or {}
            request_delta = max(0, int(latency_after.get("count", 0)) - int(latency_before.get("count", 0)))
            latency_total_delta = max(0.0, float(latency_after.get("total_seconds", 0.0)) - float(latency_before.get("total_seconds", 0.0)))
            d["api_latency"] = {
                "requests": request_delta,
                "avg_seconds": round(latency_total_delta / request_delta, 3) if request_delta else 0.0,
                "max_seconds_process": latency_after.get("max_seconds", 0.0),
            }
            endpoint_before = latency_before.get("by_endpoint", {}) or {}
            endpoint_after = latency_after.get("by_endpoint", {}) or {}
            d["api_latency_by_endpoint"] = {}
            for endpoint, metrics in endpoint_after.items():
                prior = endpoint_before.get(endpoint, {}) or {}
                count = max(0, int(metrics.get("count", 0)) - int(prior.get("count", 0)))
                elapsed = max(0.0, float(metrics.get("total_seconds", 0.0)) - float(prior.get("total_seconds", 0.0)))
                d["api_latency_by_endpoint"][endpoint] = {
                    "requests": count,
                    "avg_seconds": round(elapsed / count, 3) if count else 0.0,
                    "total_seconds": round(elapsed, 3),
                }
            budget_after = self.client.budget.usage() if hasattr(self.client, "budget") else {}
            budget_before = getattr(self, "_api_budget_before_cycle", {}) or {}
            # This is the sum of wait time across concurrent worker threads,
            # not elapsed wall-clock time; it can exceed the scan duration.
            budget_worker_wait = round(
                max(0.0, float(budget_after.get("wait_seconds", 0.0)) - float(budget_before.get("wait_seconds", 0.0))), 3
            )
            d["api_budget_wait_worker_seconds"] = budget_worker_wait
            # Backward-compatible diagnostic key; semantics are aggregate worker-seconds.
            d["api_budget_wait_seconds"] = budget_worker_wait
            d["api_budget_wait_count"] = max(0, int(budget_after.get("wait_count", 0)) - int(budget_before.get("wait_count", 0)))
        except Exception:
            d["api_diagnostics_error"] = True
        # Empty/stale responses are not proof of an exchange holiday. Keep the
        # scheduler retrying; holiday detection must come from a trusted calendar.

        evaluate_started = _time.monotonic()
        cands: list = []
        pending_trigger_states: dict = {}
        watching = 0
        for sym, df in data.items():
            if self.scanner_lease.lost:
                d["rejects"]["scanner_lease_lost"] += 1
                break
            st = self.states[(module, sym)]
            if df is None or len(df) < 50:
                d["rejects"]["no_data"] += 1
                continue
            ind = add_indicators(df)
            f = compute_features(ind)
            if f is None:
                d["rejects"]["warmup"] += 1
                continue
            for r in open_rows.get(sym, []):
                status, rr = simulate(r, ind, cfg.session_end)
                mfe_r, mae_r, bars_held, _last_bar = measure_excursions(r, ind, cfg.session_end)
                bars_to_tp1, bars_to_tp2 = measure_target_times(r, ind, cfg.session_end)
                # Do not close a signal until all training metrics for this
                # replay have been persisted. The row remains OPEN/TP1 on any
                # transient metrics write failure, so the next scan retries it.
                metrics_persisted = True
                try:
                    self.store.update_excursions(r["id"], mfe_r, mae_r, bars_held)
                except Exception:
                    metrics_persisted = False
                    d["rejects"]["excursion_storage_error"] += 1
                    log.exception("could not persist MFE/MAE for signal id=%s", r["id"])
                try:
                    self.store.update_target_times(r["id"], bars_to_tp1, bars_to_tp2)
                except Exception:
                    metrics_persisted = False
                    d["rejects"]["target_time_storage_error"] += 1
                    log.exception("could not persist target times for signal id=%s", r["id"])
                if status != r["status"] and metrics_persisted:
                    try:
                        self.store.update_outcome(r["id"], status, rr)
                    except Exception:
                        # Keep the row open so the next cycle retries the outcome
                        # write; never abort evaluation of new signals.
                        d["rejects"]["outcome_storage_error"] += 1
                        log.exception("could not persist outcome for signal id=%s", r["id"])

            # A symbol fetched only to finish shadow timing samples must not
            # advance or arm the live Normal setup state machine.
            if module == "normal" and sym in training_only_symbols:
                d["rejects"]["entry_training_only_tracking"] += 1
                continue

            # New entries require the exact latest completed 5m candle.
            stale = f.bar_ts != expected
            if stale:
                d["rejects"]["stale_data"] += 1
                continue

            # A pause suppresses new signal decisions but leaves existing open-signal
            # outcome tracking above this point active.
            if self.paused:
                d["rejects"]["paused"] += 1
                continue

            # Process the Normal lifecycle once per newly completed 5m candle.
            if module == "normal" and _on("ENABLE_NORMAL"):
                state = dict(st.normal_state or {})
                last_raw = state.get("last_bar")
                if not last_raw:
                    state = {"phase":"IDLE","side":0,"last_bar":f.bar_ts.isoformat(),"cooldown_remaining":0,"invalidated":False}
                    try:
                        self.store.save_normal_state(day,sym,state); st.normal_state=state
                    except Exception:
                        d["rejects"]["state_storage_error"] += 1
                        log.exception("could not persist startup baseline for %s",sym)
                    continue
                last_bar = pd.Timestamp(last_raw)
                if last_bar.tzinfo is None: last_bar=last_bar.tz_localize(IST)
                if f.bar_ts <= last_bar: continue
                phase=state.get("phase","IDLE"); side=int(state.get("side",0) or 0)
                gap=f.bar_ts-last_bar
                state, gap_reset = _recover_normal_state_after_gap(state, gap)
                if gap_reset:
                    # Stale ARMED candidates reset, but persisted cooldown remains
                    # active so a missed scan/restart cannot bypass duplicate protection.
                    phase = state.get("phase", "IDLE")
                    side = int(state.get("side", 0) or 0)
                    d["rejects"]["state_gap_reset"] += 1
                def arm_candidate(candidate_side):
                    candidate = _normal_candidate(sym, candidate_side, f, mod)
                    if candidate["score"] < cfg.early_score_min:
                        d["rejects"]["candidate_below_early_score"] += 1
                        return None
                    return {
                        "phase": "ARMED",
                        "side": candidate_side,
                        "armed_bar": f.bar_ts.isoformat(),
                        "cooldown_remaining": 0,
                        "invalidated": False,
                        "candidate": candidate,
                    }

                def try_confirm(candidate_state):
                    candidate = candidate_state.get("candidate") or {}
                    if int(candidate.get("score", 0)) < cfg.score_min:
                        return False
                    if not mod.confirmation_gate(f, side):
                        d["rejects"]["candidate_waiting_di"] += 1
                        return False
                    try:
                        sig, why = mod.evaluate(st.info, ind, f, Ctx(ignore_time=force))
                    except Exception:
                        sig, why = None, "eval_error"
                        log.exception("evaluate %s/%s failed", module, sym)
                    if sig is None:
                        d["rejects"][why or "candidate_not_confirmed"] += 1
                        return False
                    history = list(candidate.get("history") or [])[-3:]
                    sig.indicator_snapshot = dict(history[-1] if history else {})
                    sig.indicator_snapshot.update({
                        "candidate_id": candidate.get("candidate_id"),
                        "candidate_origin_bar": candidate.get("origin_bar"),
                        "candidate_age_bars": candidate.get("age_bars", 0),
                        "candidate_history": history,
                    })
                    ml = self._ml_decision(sig.indicator_snapshot, sig.side)
                    if ml.get("prob") is not None:
                        sig.indicator_snapshot["ml"] = ml
                    if ml.get("blocked"):
                        d["rejects"]["ml_gate"] += 1
                        return False
                    cands.append(sig)
                    candidate_state.update({
                        "phase": "TRIGGERED",
                        "side": side,
                        "trigger_bar": f.bar_ts.isoformat(),
                        "cooldown_remaining": 4,
                        "invalidated": False,
                        "last_candidate": _candidate_result(candidate, "CONFIRMED"),
                    })
                    candidate_state.pop("candidate", None)
                    candidate_state["last_bar"] = f.bar_ts.isoformat()
                    pending_trigger_states[(sym, f.bar_ts.isoformat())] = dict(candidate_state)
                    d["rejects"]["candidate_confirmed"] += 1
                    return True

                if phase == "IDLE":
                    side = mod.setup_side(f)
                    if side:
                        armed = arm_candidate(side)
                        if armed is not None:
                            state.update(armed)
                            if not try_confirm(state):
                                d["rejects"]["candidate_armed"] += 1
                        else:
                            state.update({"phase": "IDLE", "side": 0, "candidate": None})
                    else:
                        d["rejects"]["setup_not_armed"] += 1
                elif phase == "ARMED":
                    current_side = mod.setup_side(f)
                    candidate = state.get("candidate")
                    if current_side != side:
                        if candidate:
                            state["last_candidate"] = _candidate_result(
                                candidate, "INVALIDATED", "core_alignment_lost"
                            )
                        state.update({
                            "phase": "IDLE", "side": 0, "candidate": None,
                            "cooldown_remaining": 0, "invalidated": False,
                        })
                        d["rejects"]["candidate_invalidated"] += 1
                        # A genuinely opposite setup may start a new candidate on this bar.
                        if current_side:
                            side = current_side
                            armed = arm_candidate(side)
                            if armed is not None:
                                state.update(armed)
                                if not try_confirm(state):
                                    d["rejects"]["candidate_armed"] += 1
                    else:
                        if not candidate:
                            candidate = _normal_candidate(sym, side, f, mod)
                        else:
                            candidate = _refresh_normal_candidate(candidate, f, mod)
                        state["candidate"] = candidate
                        if try_confirm(state):
                            pass
                        elif int(candidate.get("age_bars", 0)) >= cfg.candidate_expiry_bars:
                            state["last_candidate"] = _candidate_result(
                                candidate, "EXPIRED", "confirmation_window_expired"
                            )
                            state.update({
                                "phase": "IDLE", "side": 0, "candidate": None,
                                "cooldown_remaining": 0, "invalidated": False,
                            })
                            d["rejects"]["candidate_expired"] += 1
                        else:
                            d["rejects"]["candidate_monitoring"] += 1
                elif phase == "TRIGGERED":
                    # The trigger candle is persisted independently. The next
                    # completed candle begins the four-bar cooldown.
                    state = _triggered_to_cooldown(state, mod.setup_side(f))
                    d["rejects"]["triggered_to_cooldown"] += 1
                elif phase == "COOLDOWN":
                    state = _cooldown_state_after_bar(state, mod.setup_side(f))
                    if state.get("phase") == "IDLE":
                        d["rejects"]["cooldown_rearmed"] += 1
                    else:
                        d["rejects"]["cooldown_locked"] += 1
                else:
                    state = {"phase": "IDLE", "side": 0, "cooldown_remaining": 0, "invalidated": False}
                    d["rejects"]["unknown_state_reset"] += 1
                state["last_bar"]=f.bar_ts.isoformat()
                if (sym, f.bar_ts.isoformat()) not in pending_trigger_states:
                    try:
                        self.store.save_normal_state(day,sym,state); st.normal_state=state
                    except Exception:
                        cands=[x for x in cands if not (x.symbol==sym and x.bar_ts==f.bar_ts)]
                        d["rejects"]["state_storage_error"] += 1
                        log.exception("could not persist Normal state for %s; signal suppressed",sym)
                if state.get("phase") in ("ARMED","TRIGGERED","COOLDOWN"): watching += 1
                continue
            else:
                # The Normal state machine owns all live entry decisions.
                continue
        d["watching"] = watching
        d["evaluate_seconds"] = round(_time.monotonic() - evaluate_started, 3)
        dispatch_started = _time.monotonic()
        d["_persisted_candidates"] = set()
        self._cycle_started_monotonic = cycle_started
        try:
            if self.scanner_lease.lost:
                d["rejects"]["scanner_lease_lost"] += 1
                cands.clear()
                pending_trigger_states.clear()
            d["signals"] = self._dispatch(module, cfg, cands, now, force, d)
        finally:
            persisted_candidates = d.pop("_persisted_candidates", set())
            for (sym, bar_ts), triggered_state in pending_trigger_states.items():
                final_state = _trigger_state_after_persist(
                    triggered_state, (sym, bar_ts) in persisted_candidates
                )
                try:
                    self.store.save_normal_state(day, sym, final_state)
                    self.states[(module, sym)].normal_state = final_state
                except Exception:
                    d["rejects"]["trigger_state_storage_error"] += 1
                    log.exception("could not commit trigger lifecycle state for %s", sym)
            self._cycle_started_monotonic = None
        d["dispatch_seconds"] = round(_time.monotonic() - dispatch_started, 3)
        if module == "normal":
            try:
                from .entry_training import observe_completed_bars
                d["entry_training_updates"] = observe_completed_bars(self.store, day, data, through_ts=expected)
            except Exception:
                # Research collection is best-effort and runs only after live dispatch.
                d["entry_training_error"] = True
                log.exception("one-day entry training observation failed; live scanner continues")
        # Quote tracking runs after alert dispatch so optional observations cannot delay alerts.
        if OPTION_PREMIUM_TRACKING and open_rows:
            try:
                self._track_option_quotes(open_rows, now, d)
            except Exception:
                d["rejects"]["option_tracking_error"] += 1
                log.exception("option premium tracking failed; live signals remain unaffected")
        d["duration_seconds"] = round(_time.monotonic() - cycle_started, 3)
        log.info(
            "scan %s scope=%s symbols=%d loaded=%d fresh=%d normal_candidates=%d normal_sent=%d "
            "watching=%d fetch=%.2fs evaluate=%.2fs dispatch=%.2fs total=%.2fs "
            "api_requests=%d api_failures=%d api_avg=%.3fs budget_worker_wait=%.2fs rejects=%s",
            module, d["scope"], d["symbols"], d["loaded"], d.get("fresh", 0),
            len(cands), d["signals"],
            d["watching"], d["fetch_seconds"], d["evaluate_seconds"], d["dispatch_seconds"],
            d["duration_seconds"], d.get("api_requests", 0), d.get("api_failures", 0),
            (d.get("api_latency") or {}).get("avg_seconds", 0.0),
            d.get("api_budget_wait_worker_seconds", 0.0), dict(d["rejects"].most_common(6)),
        )
        return d

    def _dispatch(self, module: str, cfg, cands: list, now: datetime, force: bool, d: dict) -> int:
        """Persist and deliver eligible signals; fetch optional option quotes in one batch."""
        day = now.date()
        d.setdefault("_persisted_candidates", set())
        cands.sort(key=lambda s: -s.score)
        sent = 0
        dispatch_counts = {"input": len(cands), "option_resolved": 0, "persisted": 0,
                           "telegram_attempted": 0, "telegram_ok": 0, "telegram_failed": 0}
        if self.scanner_lease.lost:
            d["rejects"]["scanner_lease_lost"] += 1
            return 0
        self._deliver_pending(d, now)
        already = self.store.count_today(module, day)
        cd = getattr(cfg, "cooldown_bars", 0)

        # Resolve all eligible contracts first. A single batched LTP request avoids
        # one blocking HTTP request per signal and keeps the candle scan responsive.
        prepared = []
        for sig in cands:
            if cd:
                # Cooldown is symbol-wide: an opposite-direction signal
                # must not bypass the four completed-candle lock.
                last = self.store.last_signal_ts(module, sig.symbol)
                if last is not None:
                    if signal_cooldown_active(sig.bar_ts, last, cd):
                        d["rejects"]["cooldown"] += 1
                        continue
            sig.forced = force
            sig.option = self._option_for(sig, now)
            if sig.option is None:
                d["rejects"]["option_unavailable"] += 1
                available = len((self.uni.options or {}).get(
                    getattr(getattr(sig, "info", None), "underlying", ""), []
                )) if self.uni else 0
                log.warning(
                    "dispatch option unavailable symbol=%s underlying=%s side=%s option_records=%d",
                    sig.symbol, getattr(sig.info, "underlying", ""), sig.side, available,
                )
                continue
            prepared.append(sig)
        dispatch_counts["option_resolved"] = len(prepared)

        # Compare nearby strikes using one batched quote request. An unverified
        # ATM fallback is never emitted when the liquidity hard gate is enabled.
        candidate_keys = list(dict.fromkeys(
            candidate.get("_key")
            for sig in prepared
            for candidate in (sig.option.get("_candidates") or [])
            if candidate.get("_key")
        ))
        candidate_quotes = {}
        if candidate_keys:
            try:
                candidate_quotes = self.client.full_quotes(candidate_keys) or {}
            except Exception as exc:
                log.warning("optional nearby-strike quote batch failed: %s", type(exc).__name__)
        for sig in prepared:
            candidates = sig.option.pop("_candidates", None)
            if not candidates:
                continue
            evaluated = []
            atm = candidates[0]
            atm_raw = None
            for candidate in candidates:
                raw = candidate_quotes.get(candidate["_key"])
                if raw is None:
                    raw = next((value for value in candidate_quotes.values()
                                if isinstance(value, dict)
                                and value.get("instrument_token") == candidate["_key"]), None)
                if candidate is atm:
                    atm_raw = raw
                metrics = snapshot_metrics(raw) if raw is not None else {}
                valid, reason = validate_option_liquidity(
                    metrics, OPTION_MIN_VOLUME, OPTION_MIN_OI,
                    OPTION_MAX_SPREAD_PCT, OPTION_MAX_QUOTE_AGE_SEC,
                )
                if valid:
                    distance = abs(float(candidate["strike"]) - float(sig.entry))
                    evaluated.append((metrics.get("spread_pct", 999.0),
                                      -int(metrics.get("volume") or 0),
                                      -int(metrics.get("oi") or 0), distance,
                                      candidate, raw, metrics))
                else:
                    d["rejects"][f"strike_{reason}"] += 1
            if evaluated:
                _spread, _volume, _oi, _distance, selected, raw, metrics = min(evaluated, key=lambda item: item[:4])
                status = "LIQUIDITY_VERIFIED"
            else:
                selected, raw = atm, atm_raw
                metrics = snapshot_metrics(raw) if raw is not None else {}
                status = "ATM_FALLBACK_UNVERIFIED"
            selected = dict(selected)
            # Do not reject an unverified ATM fallback yet. The selected contract
            # is subscribed below, and its live quote gets one final chance to
            # satisfy the same hard liquidity rules before persistence.
            selected.update({
                "selection_status": status,
                "atm_reference": "FUTURES_PROXY" if getattr(getattr(sig, "info", None), "is_index", False) else "CASH_SPOT",
                # Only a quote that passed validation may override a newer
                # WebSocket quote later in this dispatch pass.
                "_candidate_snapshot": raw if status == "LIQUIDITY_VERIFIED" else None,
                **metrics,
            })
            sig.option = selected

        # Subscribe only the final selected contract, not every nearby candidate.
        if self.market_stream is not None:
            for sig in prepared:
                key = sig.option.get("_key")
                if key and key not in self._stream_keys:
                    self._stream_keys.append(key)
                    base_keys = [item.key for item in self.uni.normal if item.key] if self.uni else []
                    base_set = set(base_keys)
                    option_keys = [item for item in self._stream_keys if item not in base_set][-1000:]
                    self._stream_keys = list(dict.fromkeys(base_keys + option_keys))
                    self._stream_keys_dirty = True

        # Apply all lazily selected option subscriptions in one reconnect per scan,
        # not one reconnect per candidate contract.
        self._sync_market_stream_keys()

        # A lazy option subscription causes one feed resubscribe. Give it a
        # short bounded window to deliver the first fresh exchange tick before
        # falling back to REST; this does not relax the quote-age requirement.
        streamed_option_quotes = {}
        if self.market_stream is not None and prepared:
            option_keys = list(dict.fromkeys(
                sig.option.get("_key") for sig in prepared if sig.option.get("_key")
            ))
            try:
                streamed_option_quotes = self.market_stream.wait_for_quotes(
                    option_keys,
                    max_age_sec=OPTION_MAX_QUOTE_AGE_SEC,
                    timeout_sec=2.0,
                )
            except Exception:
                log.exception("bounded wait for fresh selected-option quotes failed")

        # Quote snapshots provide bid/ask, volume and OI; enabled liquidity gates fail closed.
        if (OPTION_MARKET_SNAPSHOT or OPTION_LIQUIDITY_CHECKS or OPTION_PREMIUM_TRACKING or self.market_stream is not None) and prepared:
            option_keys = list(dict.fromkeys(
                sig.option.get("_key") for sig in prepared if sig.option.get("_key")
            ))
            snapshots = {
                key: stream_quote_snapshot(value)
                for key, value in streamed_option_quotes.items()
            }
            if self.market_stream is not None:
                for key in option_keys:
                    raw_snapshot = stream_quote_snapshot(self.market_stream.quote(key))
                    if raw_snapshot:
                        snapshots[key] = raw_snapshot
            for sig in prepared:
                key = sig.option.get("_key")
                raw_snapshot = sig.option.pop("_candidate_snapshot", None)
                if key and raw_snapshot is not None:
                    # Candidate selection already validated this quote; prefer it over
                    # an unvalidated/stale stream cache entry for this signal.
                    snapshots[key] = raw_snapshot
            # Candidate discovery quotes may be stale, incomplete, or absent.
            # Only a quote already accepted into the final snapshot map satisfies
            # the selected contract. Do not suppress the selected-contract REST
            # fallback merely because its key appeared in the earlier candidate
            # batch; this was causing option_quote_missing for otherwise valid
            # ATM fallbacks when the stream had not delivered its first tick.
            needs_rest = [key for key in option_keys if key not in snapshots]
            # Premium tracking needs a signal-time entry reference. A newly added
            # WebSocket subscription may not have produced its first tick yet, so
            # use the same batched optional REST snapshot as a best-effort fallback.
            # Failure remains non-blocking unless the separate liquidity gate is enabled.
            if needs_rest and (OPTION_MARKET_SNAPSHOT or OPTION_LIQUIDITY_CHECKS or OPTION_PREMIUM_TRACKING):
                try:
                    snapshots.update(self.client.full_quotes(needs_rest) or {})
                except Exception as exc:
                    log.warning("optional full option quote snapshot failed: %s", type(exc).__name__)
            retained = []
            for sig in prepared:
                key = sig.option.get("_key")
                raw = snapshots.get(key)
                if raw is None:
                    raw = next((value for value in snapshots.values()
                                if isinstance(value, dict) and value.get("instrument_token") == key), None)
                if raw is None:
                    if OPTION_LIQUIDITY_CHECKS:
                        d["rejects"]["option_quote_missing"] += 1
                        continue
                    retained.append(sig)
                    continue
                metrics = snapshot_metrics(raw)
                sig.option.update(metrics)
                if OPTION_LIQUIDITY_CHECKS:
                    valid, reason = validate_option_liquidity(
                        metrics, OPTION_MIN_VOLUME, OPTION_MIN_OI,
                        OPTION_MAX_SPREAD_PCT, OPTION_MAX_QUOTE_AGE_SEC,
                    )
                    if not valid:
                        d["rejects"][f"option_{reason}"] += 1
                        continue
                    # A fresh stream/REST quote has now verified the selected
                    # fallback contract; keep its status truthful in the alert.
                    sig.option["selection_status"] = "LIQUIDITY_VERIFIED"
                retained.append(sig)
            prepared = retained

        # Never persist the raw broker payload in signal details/training rows.
        for sig in prepared:
            sig.option.pop("_candidate_snapshot", None)

        quotes = {}
        if OPTION_QUOTE and prepared:
            missing = [sig.option.get("_key") for sig in prepared
                       if sig.option.get("_key") and not sig.option.get("ltp")]
            keys = list(dict.fromkeys(missing))
            if keys:
                try:
                    quotes = self.client.ltp(keys) or {}
                except Exception as e:
                    log.warning("batched optional option LTP failed: %s", type(e).__name__)
        for sig in prepared:
            key = sig.option.pop("_key", None)
            sig.option["instrument_key"] = key
            if key and OPTION_QUOTE and not sig.option.get("ltp"):
                sig.option["ltp"] = quotes.get(key)
            if OPTION_PREMIUM_TRACKING:
                sig.option_tracking = initial_option_tracking(
                    key, sig.option, OPTION_MAX_QUOTE_AGE_SEC,
                    OPTION_EST_ROUND_TRIP_FEE_PCT, OPTION_EST_SLIPPAGE_BPS_PER_SIDE,
                )
            else:
                sig.option_tracking = {"instrument_key": key, "tracking_status": "DISABLED"}
            if sig.option.get("selection_status"):
                sig.option_tracking["selection_status"] = sig.option["selection_status"]
                sig.option_tracking["atm_reference"] = sig.option.get("atm_reference")

        accepted = 0
        entry_training_signals = []
        delivery_queue = []
        for sig in prepared:
            if self.scanner_lease.lost:
                d["rejects"]["scanner_lease_lost"] += 1
                break
            if already + accepted >= cfg.daily_cap:
                d["rejects"]["daily_cap"] += 1
                continue
            if accepted >= cfg.per_cycle_top:
                d["rejects"]["cycle_top_n"] += 1
                continue
            message = format_signal(sig)
            shadow = None
            try:
                from .telegram_polling import get_persistent_state
                if get_persistent_state(self.store, "training_shadow_mode", False):
                    from .training import shadow_result
                    proposal = get_persistent_state(self.store, "training_proposal", None)
                    shadow = shadow_result(getattr(sig, "indicator_snapshot", {}), proposal)
            except Exception:
                log.exception("shadow evaluation failed; live signal remains unaffected")
            row = {"module": module, "symbol": sig.symbol, "side": sig.side, "bar_ts": sig.bar_ts.to_pydatetime(),
                   "trade_day": sig.bar_ts.date(), "entry": sig.entry, "sl": sig.sl, "tp1": sig.tp1, "tp2": sig.tp2,
                   "score": sig.score, "trig": sig.trigger, "cost_r": TRAINING_COST_R,
                   "option_tracking": dict(getattr(sig, "option_tracking", {}) or {}),
                    "details": {"reasons": sig.reasons, "atr": sig.atr, "forced": force,
                               "indicator_snapshot": getattr(sig, "indicator_snapshot", {}), "shadow": shadow,
                               "option": dict(sig.option or {}), "telegram_text": message}}
            if self.scanner_lease.lost:
                d["rejects"]["scanner_lease_lost"] += 1
                break
            # Fetch/evaluation/option validation may take several minutes. Recheck
            # the candle immediately before persistence so an old candidate can
            # never become a late alert after a slow scan.
            cycle_started = getattr(self, "_cycle_started_monotonic", None)
            if cycle_started is not None:
                elapsed_since_cycle_start = max(0.0, _time.monotonic() - cycle_started)
                dispatch_now = now + timedelta(seconds=elapsed_since_cycle_start)
                if not dispatch_bar_is_fresh(sig.bar_ts, dispatch_now):
                    d["rejects"]["stale_before_dispatch"] += 1
                    continue
            try:
                sid = self.store.add_signal(row)
            except Exception:
                d["rejects"]["storage_error"] += 1
                log.exception("could not persist signal %s/%s; alert was not sent", module, sig.symbol)
                continue
            if sid is None:
                d["_persisted_candidates"].add((sig.symbol, sig.bar_ts.isoformat()))
                d["rejects"]["duplicate"] += 1
                continue
            d["_persisted_candidates"].add((sig.symbol, sig.bar_ts.isoformat()))
            accepted += 1
            dispatch_counts["persisted"] += 1
            if module == "normal":
                entry_training_signals.append((sid, sig))
            log.info("SIGNAL %s %s %s score=%d entry=%.2f sl=%.2f", module, sig.symbol, sig.side, sig.score,
                     sig.entry, sig.sl)
            dispatch_counts["telegram_attempted"] += 1
            if self.notify is send:
                # Persist eligible alerts first, then batch delivery. Telegram limits
                # a chat to roughly one message/second; individual sends can add
                # over a minute to a high-signal scan.
                delivery_queue.append((sid, message))
            else:
                try:
                    result = self.notify(message)
                    ok = result is not False
                    delivery_error = None if ok else "notify returned false"
                except Exception as e:
                    ok = False
                    delivery_error = str(e)
                    log.exception("Telegram delivery failed for signal id=%s", sid)
                try:
                    self.store.mark_notification(sid, ok, delivery_error)
                except Exception:
                    d["rejects"]["delivery_state_error"] += 1
                    log.exception("could not persist Telegram delivery state for signal id=%s", sid)
                if ok:
                    sent += 1
                    dispatch_counts["telegram_ok"] += 1
                else:
                    dispatch_counts["telegram_failed"] += 1
                    d["rejects"]["telegram_failed"] += 1

        if delivery_queue:
            if self.scanner_lease.lost:
                d["rejects"]["scanner_lease_lost"] += 1
                # Leave persisted rows pending so the next lease holder can retry.
                batch_results = [False] * len(delivery_queue)
            else:
                try:
                    batch_results = send_batch([
                        {"text": text, "signal_id": signal_id}
                        for signal_id, text in delivery_queue
                    ])
                except Exception:
                    log.exception("batched Telegram delivery failed")
                    batch_results = [False] * len(delivery_queue)
            if len(batch_results) != len(delivery_queue):
                log.error("batched Telegram result count mismatch expected=%d actual=%d",
                          len(delivery_queue), len(batch_results))
                batch_results = list(batch_results[:len(delivery_queue)]) + [
                    False
                ] * max(0, len(delivery_queue) - len(batch_results))
            for (signal_id, _text), ok in zip(delivery_queue, batch_results):
                try:
                    self.store.mark_notification(
                        signal_id, bool(ok),
                        None if ok else "batched Telegram delivery failed",
                    )
                except Exception:
                    d["rejects"]["delivery_state_error"] += 1
                    log.exception("could not persist Telegram delivery state for signal id=%s", signal_id)
                if ok:
                    sent += 1
                    dispatch_counts["telegram_ok"] += 1
                else:
                    dispatch_counts["telegram_failed"] += 1
                    d["rejects"]["telegram_failed"] += 1
        d["dispatch_counts"] = dispatch_counts
        dispatch_rejects = {
            key: value for key, value in d["rejects"].items()
            if key in {"option_unavailable", "option_quote_missing", "option_quote_stale",
                       "option_spread_too_wide", "option_volume_low", "option_oi_low",
                       "stale_before_dispatch", "storage_error", "duplicate", "daily_cap",
                       "cycle_top_n", "telegram_failed", "delivery_state_error"}
        }
        log.info("dispatch summary module=%s counts=%s rejects=%s", module,
                 dispatch_counts, dispatch_rejects)
        if module == "normal" and entry_training_signals:
            try:
                from .entry_training import record_signals
                record_signals(self.store, entry_training_signals, day)
            except Exception:
                # Persist research data only after all live signal notifications were attempted.
                log.exception("batch entry timing registration failed; live alerts already dispatched")
        return sent

    def _deliver_pending(self, d: dict, now: datetime):
        if self.last_outbox_retry_at and now - self.last_outbox_retry_at < timedelta(minutes=5):
            return
        self.last_outbox_retry_at = now
        try:
            pending = self.store.pending_notifications(limit=25)
        except Exception:
            d["rejects"]["outbox_read_error"] += 1
            log.exception("could not read Telegram outbox")
            return
        if self.scanner_lease.lost:
            d["rejects"]["scanner_lease_lost"] += 1
            return
        if self.notify is send and pending:
            try:
                results = send_batch([
                    {"text": item["text"], "signal_id": item["id"]}
                    for item in pending
                ])
            except Exception:
                log.exception("batched Telegram outbox retry failed")
                results = [False] * len(pending)
            if len(results) != len(pending):
                results = list(results[:len(pending)]) + [False] * max(0, len(pending) - len(results))
            for item, ok in zip(pending, results):
                try:
                    self.store.mark_notification(item["id"], bool(ok),
                        None if ok else "batched Telegram retry failed")
                except Exception:
                    d["rejects"]["telegram_retry_failed"] += 1
                    log.exception("could not persist Telegram retry state for signal id=%s", item["id"])
                if not ok: d["rejects"]["telegram_retry_failed"] += 1
            return
        for item in pending:
            if self.scanner_lease.lost:
                d["rejects"]["scanner_lease_lost"] += 1
                break
            try:
                result = self.notify(item["text"])
                ok = result is not False
                self.store.mark_notification(item["id"], ok, None if ok else "notify returned false")
                if not ok: d["rejects"]["telegram_retry_failed"] += 1
            except Exception as e:
                try: self.store.mark_notification(item["id"], False, str(e))
                except Exception: log.exception("could not persist Telegram retry failure")
                d["rejects"]["telegram_retry_failed"] += 1
                log.exception("Telegram retry failed for signal id=%s", item["id"])
    def _track_option_quotes(self, open_rows: dict, now: datetime, diag: dict):
        """Track fresh option quotes for persisted open signals; never gate signals."""
        rows = [row for items in open_rows.values() for row in items]
        keyed = []
        for row in rows:
            tracking = row.get("option_tracking") or {}
            if isinstance(tracking, str):
                try:
                    import json
                    tracking = json.loads(tracking)
                except Exception:
                    tracking = {}
            key = tracking.get("instrument_key")
            if key:
                keyed.append((row, key, tracking))
                if self.market_stream is not None and key not in self._stream_keys:
                    self._stream_keys.append(key)
                    base_keys = [item.key for item in self.uni.normal if item.key] if self.uni else []
                    base_set = set(base_keys)
                    option_keys = [item for item in self._stream_keys if item not in base_set][-1000:]
                    self._stream_keys = list(dict.fromkeys(base_keys + option_keys))
                    self._stream_keys_dirty = True
        if not keyed:
            return
        self._sync_market_stream_keys()
        snapshots = {}
        if self.market_stream is not None:
            for _row, key, _tracking in keyed:
                raw = stream_quote_snapshot(self.market_stream.quote(key))
                if raw:
                    snapshots[key] = raw

        # A disconnected/stale WebSocket must not silently stop premium
        # excursion tracking. Batch only contracts whose stream quote is
        # missing or older than the same freshness limit used by the tracker.
        def quote_for(key):
            raw = snapshots.get(key)
            if raw is None:
                raw = next((value for value in snapshots.values()
                            if isinstance(value, dict) and value.get("instrument_token") == key), None)
            return raw

        rest_keys = []
        for _row, key, _tracking in keyed:
            raw = quote_for(key)
            metrics = snapshot_metrics(raw) if raw is not None else {}
            age = metrics.get("quote_age_sec")
            if age is None or age > OPTION_MAX_QUOTE_AGE_SEC:
                if key not in rest_keys:
                    rest_keys.append(key)
        if rest_keys:
            full_quotes = getattr(self.client, "full_quotes", None)
            if callable(full_quotes):
                try:
                    rest_snapshots = full_quotes(rest_keys) or {}
                    if isinstance(rest_snapshots, dict):
                        for key in rest_keys:
                            rest_raw = rest_snapshots.get(key)
                            if rest_raw is None:
                                rest_raw = next((value for value in rest_snapshots.values()
                                                 if isinstance(value, dict)
                                                 and value.get("instrument_token") == key), None)
                            if rest_raw is not None:
                                # Replace a stale direct-key stream quote even
                                # when the REST response is keyed by token.
                                snapshots[key] = rest_raw
                except Exception as exc:
                    log.warning("optional option-tracking REST fallback failed: %s", type(exc).__name__)

        for row, key, old in keyed:
            raw = quote_for(key)
            if raw is None:
                continue
            metrics = snapshot_metrics(raw)
            updated = update_option_tracking(old, metrics, OPTION_MAX_QUOTE_AGE_SEC)
            if updated != old:
                try:
                    self.store.update_option_tracking(row["id"], updated)
                except Exception:
                    diag["rejects"]["option_tracking_storage_error"] += 1
                    log.exception("could not persist option premium metrics for signal id=%s", row["id"])

    def _option_for(self, sig: Signal, now: datetime) -> Optional[dict]:
        if not self.uni or not sig.info:
            return None
        rec = pick_option(self.uni, sig.info.underlying, sig.entry, sig.side, now, sig.info.is_index)
        if not rec:
            return None
        # Keep the instrument key internal until all candidate contracts are
        # collected and quoted in one optional batch request.
        candidates = nearby_options(
            self.uni, sig.info.underlying, sig.entry, sig.side, now, candidate_count=5,
        )
        if not candidates:
            return None
        atm = candidates[0]
        return {
            "tsym": atm.tsym, "lot": atm.lot, "strike": atm.strike,
            "ltp": None, "_key": atm.key,
            "_candidates": [
                {"tsym": rec.tsym, "lot": rec.lot, "strike": rec.strike,
                 "ltp": None, "_key": rec.key}
                for rec in candidates
            ],
        }

    def _sync_market_stream_keys(self):
        if self.market_stream is not None and self._stream_keys_dirty:
            self.market_stream.set_keys(self._stream_keys)
            self._stream_keys_dirty = False

    # ------------------------------------------------------------------ orchestration
    def run_boundary(self, now: datetime, only: Optional[str] = None, force: bool = False) -> dict:
        """Run every module that is active at `now`. Returns {module: diag}."""
        if not self.lock.acquire(blocking=False):
            self.last_cycle_busy_count += 1
            return {"busy": True}
        # The local mutex prevents scheduler-vs-/force overlap in this process;
        # the PostgreSQL lease additionally prevents overlapping Render
        # instances from running the same expensive 150-symbol scan.
        if not self.scanner_lease.acquire():
            self.scanner_lease_standby = bool(self.scanner_lease.contended)
            self.last_cycle_busy_count += 1
            self.lock.release()
            return {"busy": True, "scanner_lease": "held_by_another_instance"}
        self.scanner_lease_standby = False
        started_at = datetime.now(IST)
        self.last_cycle_started_at = started_at.isoformat(timespec="seconds")
        out = {}
        try:
            self.scanner_lease.start_heartbeat()
            self.ensure_universe(now)
            t = floor5(now).time()
            for m, enabled in (("normal", _on("ENABLE_NORMAL")),):
                if only and only != m:
                    continue
                if not enabled and not force:
                    continue
                cfg = MODULES[m][1]
                active = NORMAL.first_signal <= t <= NORMAL.session_end
                if not (active or force):
                    continue
                try:
                    out[m] = self.cycle(m, now, force)
                except Exception as e:
                    self.last_error = f"{m}: {e}"
                    log.exception("cycle %s failed", m)
                    out[m] = {"error": f"{type(e).__name__}: {str(e)[:240]}"}
                    if getattr(self.client, "auth_failed", False):
                        self._alert_once(
                            "auth",
                            "⚠️ <b>Upstox token rejected (401/403) — update "
                            "UPSTOX_ANALYTICS_TOKEN (preferred) or the legacy "
                            "UPSTOX_ACCESS_TOKEN</b>",
                            now,
                        )
            self.last_cycle_result = {
                name: {
                    key: value for key, value in result.items()
                    if key in (
                        "scope", "symbols", "loaded", "fresh", "signals",
                        "watching", "duration_seconds",
                        "fetch_seconds", "evaluate_seconds", "dispatch_seconds",
                        "api_requests", "api_failures", "api_latency",
                        "api_latency_by_endpoint", "api_budget_wait_seconds",
                        "api_budget_wait_count", "error",
                    )
                }
                for name, result in out.items() if isinstance(result, dict)
            }
            normal_result = out.get("normal")
            if isinstance(normal_result, dict):
                if normal_result.get("error"):
                    self.last_cycle_error = str(normal_result["error"])[:240]
                else:
                    expected = int(normal_result.get("symbols") or 0)
                    loaded = int(normal_result.get("loaded") or 0)
                    fresh = int(normal_result.get("fresh") or 0)
                    minimum_loaded = max(1, int(expected * 0.90)) if expected else 1
                    idle_cycle = normal_result.get("scope") == "idle" and expected == 0
                    if idle_cycle or (expected > 0 and loaded >= minimum_loaded and fresh >= minimum_loaded):
                        # A tracking-window cycle with no open signals or armed
                        # setups is valid idle work, not a 0/0 data failure.
                        self.last_successful_cycle_at = datetime.now(IST).isoformat(timespec="seconds")
                        self.last_cycle_error = ""
                    else:
                        self.last_cycle_error = f"normal_scan_incomplete:loaded={loaded}/{expected},fresh={fresh}/{expected}"
            elif out:
                self.last_cycle_error = "normal_scan_not_run"
            return out
        except Exception as e:
            self.last_cycle_error = f"{type(e).__name__}: {str(e)[:240]}"
            raise
        finally:
            self.last_cycle_completed_at = datetime.now(IST).isoformat(timespec="seconds")
            self.scanner_lease.release()
            self.lock.release()

    def _alert_once(self, key: str, text: str, now: datetime, every_min: int = 60):
        last = self.last_heartbeat.get("alert:" + key)
        if last is None or now - last > timedelta(minutes=every_min):
            self.last_heartbeat["alert:" + key] = now
            self.notify(text)

    def housekeeping(self, now: datetime):
        """Pre-warm, heartbeat and end-of-day summary. Cheap; called every few seconds."""
        if now.weekday() >= 5:
            return
        self.ensure_universe(now)
        if self.market_stream is not None:
            try:
                feed_state = self.market_stream.diagnostics()
                if not feed_state.get("thread_alive"):
                    self.market_stream.start(self._stream_keys)
            except Exception:
                log.exception("market feed worker restart check failed")
        t = now.time()
        if ENGINE.prewarm_nse <= t < time(9, 15):
            self.prewarm(now, "nse")
        if ENGINE.heartbeat_min:
            for m in ("normal",):
                d = self.diag.get(m)
                if not d or d.get("scope") not in ("full",):
                    continue
                last = self.last_heartbeat.get(m)
                if last is None or now - last >= timedelta(minutes=ENGINE.heartbeat_min):
                    self.last_heartbeat[m] = now
                    self._notify_silent(self.heartbeat_text(m, d))
        if ENGINE.eod_summary:
            for tag, end in (("nse", NORMAL.session_end),):
                key = (tag, now.date())
                if key not in self.eod_sent and t >= (datetime.combine(now.date(), end) + timedelta(minutes=20)).time():
                    self.eod_sent.add(key)
                    self._notify_silent(self.eod_text(now.date(), tag))

    def _notify_silent(self, text: str):
        if _accepts_silent(self.notify):
            self.notify(text, silent=True)
        else:
            self.notify(text)

    # ------------------------------------------------------------------ reports
    def heartbeat_text(self, m: str, d: dict) -> str:
        top = ", ".join(f"{k} {v}" for k, v in d["rejects"].most_common(4)) or "-"
        return "\n".join([
            f"💓 <b>{m.upper()} scan {d['at']}</b>",
            f"<b>symbols {d['loaded']}/{d['symbols']} · normal {d['signals']}</b>",
            f"<b>watching {d.get('watching', 0)} · top rejects: {top}</b>",
        ])

    def eod_text(self, day: date, tag: str) -> str:
        mods = ("normal",)
        rows = [r for r in self.store.stats(day) if r["module"] in mods]
        if not rows:
            return f"📊 <b>EOD {tag.upper()}: no signals today</b>"
        lines = [f"📊 <b>EOD {tag.upper()} {day:%d %b}</b>"]
        for r in rows:
            wr = f"{100 * r['wins'] / r['closed']:.0f}%" if r["closed"] else "n/a"
            lines.append(f"<b>{r['module']}: {r['n']} signals · closed {r['closed']} · win {wr} · net {r['sum_r']:+.1f}R</b>")
        return "\n".join(lines)

    def status(self) -> dict:
        bud = self.client.budget.usage() if hasattr(self.client, "budget") else {}
        return {
            "started": self.started.isoformat(),
            "store": getattr(self.store, "kind", "?"),
            "universe": ({
                "ready": getattr(self.uni, "ready", True),
                "validation_errors": getattr(self.uni, "validation_errors", []),
                "configured_symbols": len(self.uni.configured_symbols),
                "validated_symbols": len(self.uni.normal),
                "invalid_symbols": self.uni.dropped,
                "stocks": sum(not item.is_index for item in self.uni.normal),
                "indices": sum(item.is_index for item in self.uni.normal),
                "total": len(self.uni.normal),
                "stock_symbols": [item.symbol for item in self.uni.normal if not item.is_index],
                "index_symbols": [item.symbol for item in self.uni.normal if item.is_index],
            } if self.uni else {}),
            "dropped": self.uni.dropped if self.uni else {},
            "api_budget": bud,
            "auth_failed": getattr(self.client, "auth_failed", False),
            "closed_days": sorted(f"{segment}:{day}" for segment, day in self.closed_days),
            "last_error": self.last_error,
            "last_cycle_started_at": self.last_cycle_started_at,
            "last_cycle_completed_at": self.last_cycle_completed_at,
            "last_successful_cycle_at": self.last_successful_cycle_at,
            "last_cycle_error": self.last_cycle_error,
            "last_cycle_result": dict(self.last_cycle_result),
            "last_cycle_busy_count": self.last_cycle_busy_count,
            "scanner_lease_lost": self.scanner_lease.lost,
        }

    def diag_json(self) -> dict:
        return {m: dict(d, rejects=dict(d["rejects"].most_common())) for m, d in self.diag.items()}


def _on(name: str) -> bool:
    from . import config
    return bool(getattr(config, name))


def _accepts_silent(fn) -> bool:
    try:
        import inspect
        return "silent" in inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return False
