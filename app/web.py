"""FastAPI application for the Normal NSE F&O signal bot.

Exactly one Gunicorn/Uvicorn worker is required because the scanner is in-process.
The strategy remains in app.mod_normal; this module only hosts the application.
"""
import hmac
import logging
import os
import threading
import time as _time
from contextlib import asynccontextmanager
from datetime import datetime, time, timedelta

import requests
from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse

from . import config, scheduler
from .config import ADMIN_TOKEN, IST
from .db import make_store
from .engine import Engine, floor5
from .telegram import send
from .telegram_polling import TelegramPoller, get_persistent_state
from .upstox import UpstoxClient
from .symbols import EXPECTED_UNIVERSE_SIZE

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"),
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("web")

engine = None
store = None
_started = False
_start_lock = threading.Lock()
_scheduler_stop = None
_telegram_poller = None
_keepalive_stop = threading.Event()
_startup_stop = threading.Event()
_startup_thread = None
_startup_error = ""


def _auth(request: Request) -> bool:
    """Fail closed; bearer header preferred, legacy query token retained."""
    expected = (ADMIN_TOKEN or "").strip()
    if not expected:
        return False
    auth = request.headers.get("Authorization", "")
    supplied = auth[7:].strip() if auth.lower().startswith("bearer ") else ""
    supplied = supplied or request.query_params.get("token", "")
    return bool(supplied) and hmac.compare_digest(supplied, expected)


def _init():
    """Initialize the service transactionally; failed partial starts are fully rolled back."""
    global engine, store, _started, _scheduler_stop, _telegram_poller, _startup_error
    with _start_lock:
        if _started:
            return

        candidate_store = None
        candidate = None
        candidate_scheduler_stop = None
        candidate_poller = None
        try:
            if config.REQUIRE_PERSISTENT_DB and not config.DATABASE_URL:
                raise RuntimeError("NEON_DATABASE_URL is required; persistent storage is mandatory")
            phase_started = _time.monotonic()
            candidate_store = make_store(config.DATABASE_URL)
            log.info("startup phase=database_initialized elapsed_seconds=%.2f", _time.monotonic() - phase_started)

            phase_started = _time.monotonic()
            candidate = Engine(UpstoxClient(), candidate_store)
            log.info("startup phase=engine_constructed elapsed_seconds=%.2f", _time.monotonic() - phase_started)
            candidate.paused = bool(get_persistent_state(candidate_store, "paused", False))
            if not config.UPSTOX_TOKEN:
                log.error(
                    "Upstox token is missing (source=%s); set UPSTOX_ANALYTICS_TOKEN "
                    "or the legacy UPSTOX_ACCESS_TOKEN",
                    config.UPSTOX_TOKEN_SOURCE,
                )

            # Start the Telegram poller before the scheduler so a poller
            # startup failure cannot leave a live scanner behind during retry.
            if config.RUN_SCHEDULER and config.TELEGRAM_TOKEN and config.TELEGRAM_CHAT_ID:
                candidate_poller = TelegramPoller(candidate, candidate_store)
                candidate_poller.start()

            if config.RUN_SCHEDULER:
                phase_started = _time.monotonic()
                candidate_scheduler_stop = scheduler.start(candidate)
                log.info("startup phase=scheduler_started elapsed_seconds=%.2f", _time.monotonic() - phase_started)

            if config.RUN_SCHEDULER:
                try:
                    send(f"<b>✅ Normal F&amp;O signal bot started {datetime.now(IST):%d %b %H:%M} IST · store {candidate_store.kind}</b>", silent=True)
                except Exception:
                    log.exception("startup notification failed; scanner remains active")

            if config.KEEPALIVE and os.getenv("RENDER_EXTERNAL_URL"):
                try:
                    _keepalive_stop.clear()
                    threading.Thread(target=_keepalive, name="keepalive", daemon=True).start()
                except Exception:
                    # Keepalive is optional and must never roll back a healthy scanner.
                    log.exception("could not start optional keepalive worker")

            engine, store = candidate, candidate_store
            _scheduler_stop = candidate_scheduler_stop
            _telegram_poller = candidate_poller
            _startup_error = ""
            _started = True
            log.info("application initialized; store=%s scheduler=%s", candidate_store.kind, config.RUN_SCHEDULER)
        except Exception as exc:
            # A scheduler/poller may already be running if a later startup step
            # failed. Stop all partially-created resources before allowing retry.
            if candidate_poller is not None:
                try:
                    candidate_poller.stop()
                except Exception:
                    log.exception("failed to stop partially-started Telegram poller")
            if candidate_scheduler_stop is not None:
                try:
                    candidate_scheduler_stop.set()
                    scheduler_thread = getattr(candidate_scheduler_stop, "thread", None)
                    if scheduler_thread is not None and scheduler_thread.is_alive():
                        scheduler_thread.join(timeout=5)
                except Exception:
                    log.exception("failed to stop partially-started scheduler")
            if candidate is not None and getattr(candidate, "market_stream", None) is not None:
                try:
                    candidate.market_stream.stop()
                except Exception:
                    log.exception("failed to stop partially-started market feed")
            if candidate_store is not None and hasattr(candidate_store, "close"):
                try:
                    candidate_store.close()
                except Exception:
                    log.exception("failed to close partially-initialized database pool")

            _keepalive_stop.set()
            engine = None
            store = None
            _scheduler_stop = None
            _telegram_poller = None
            _started = False
            _startup_error = f"{type(exc).__name__}: {str(exc)[:240]}"
            log.exception("application startup failed; background retry remains enabled")
            raise


def _startup_retry_loop():
    """Retry transient DB/network startup failures with bounded exponential backoff."""
    delay = 3.0
    while not _startup_stop.is_set():
        try:
            _init()
            if _started:
                return
        except Exception:
            log.warning("application initialization failed; retrying in %.0f seconds", delay)
        if _startup_stop.wait(delay):
            return
        delay = min(60.0, delay * 2.0)


def _keepalive():
    url = os.environ["RENDER_EXTERNAL_URL"].rstrip("/") + "/health"
    while not _keepalive_stop.wait(600):
        try:
            requests.get(url, timeout=10)
        except requests.RequestException:
            pass


def _require_engine():
    try:
        _init()
    except Exception as exc:
        return None, JSONResponse(status_code=503, content={"error": "service_initialization_failed"})
    if engine is None:
        return None, JSONResponse(status_code=503, content={"error": "service_not_initialized"})
    return engine, None


def _cycle_duration_seconds(started_at, completed_at):
    """Return elapsed scanner-cycle seconds from ISO timestamps, or None if invalid."""
    if not started_at or not completed_at:
        return None
    try:
        started = datetime.fromisoformat(str(started_at))
        completed = datetime.fromisoformat(str(completed_at))
        if started.tzinfo is None:
            started = started.replace(tzinfo=IST)
        if completed.tzinfo is None:
            completed = completed.replace(tzinfo=IST)
        return max(0.0, (completed - started).total_seconds())
    except (TypeError, ValueError, OverflowError):
        return None


def _recent_signals(limit: int = 20):
    if store is None:
        return []
    limit = max(1, min(100, limit))
    if getattr(store, "kind", "") == "postgres":
        rows = store._run(
            """SELECT id, module, symbol, side, bar_ts, entry, sl, tp1, tp2,
                      score, trig, status, r_result, mfe_r, mae_r, bars_held, details
               FROM signals ORDER BY id DESC LIMIT %s""",
            (limit,), "all")
        keys = ("id", "module", "symbol", "side", "bar_ts", "entry", "sl", "tp1",
                "tp2", "score", "trigger", "status", "r_result", "mfe_r", "mae_r", "bars_held", "details")
        return [dict(zip(keys, row)) for row in rows]
    rows = sorted(getattr(store, "rows", []), key=lambda row: row.get("id", 0), reverse=True)
    return [{key: row.get(key) for key in (
        "id", "module", "symbol", "side", "bar_ts", "entry", "sl", "tp1",
        "tp2", "score", "trig", "status", "r_result", "mfe_r", "mae_r", "bars_held", "details")} for row in rows[:limit]]


def _safe_config():
    return {
        "timezone": "Asia/Kolkata",
        "candle_interval_minutes": config.ENGINE.candle_min,
        "fetch_delay_seconds": config.ENGINE.fetch_delay_sec,
        "stale_max_bars": config.ENGINE.stale_max_bars,
        "signal_start": config.NORMAL.first_signal.strftime("%H:%M"),
        "signal_stop": config.NORMAL.last_entry.strftime("%H:%M"),
        "session_end": config.NORMAL.session_end.strftime("%H:%M"),
        "adx_min": config.NORMAL.adx_min,
        "score_min": config.NORMAL.score_min,
        "ema_fast": config.IND.ema_fast,
        "ema_slow": config.IND.ema_slow,
        "rsi_period": config.IND.rsi_n,
        "atr_period": config.IND.atr_n,
        "sl_atr": config.NORMAL.sl_atr,
        "strict": config.NORMAL.strict,
        "tp1_r": config.NORMAL.tp1_r,
        "tp2_r": config.NORMAL.tp2_r,
        "option_market_snapshot": config.OPTION_MARKET_SNAPSHOT,
        "option_liquidity_checks": config.OPTION_LIQUIDITY_CHECKS,
        "option_min_volume": config.OPTION_MIN_VOLUME,
        "option_min_oi": config.OPTION_MIN_OI,
        "option_max_spread_pct": config.OPTION_MAX_SPREAD_PCT,
        "option_max_quote_age_sec": config.OPTION_MAX_QUOTE_AGE_SEC,
        "scheduler_enabled": config.RUN_SCHEDULER,
        "upstox_stream_enabled": config.UPSTOX_STREAM_ENABLED,
        "scanner_workers": config.ENGINE.workers,
        "api_rate_budget": {
            "per_second": config.ENGINE.rate_per_sec,
            "per_minute": config.ENGINE.rate_per_min,
            "per_30_minutes": config.ENGINE.rate_per_30min,
        },
        "signal_only": True,
        "orders_enabled": False,
    }


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global _startup_thread
    if os.getenv("AUTOSTART", "1") == "1":
        _startup_stop.clear()
        _startup_thread = threading.Thread(
            target=_startup_retry_loop, name="bot-initializer", daemon=True
        )
        _startup_thread.start()
    yield
    _startup_stop.set()
    if _startup_thread is not None and _startup_thread.is_alive():
        _startup_thread.join(timeout=30)
        if _startup_thread.is_alive():
            log.error(
                "startup worker did not stop within shutdown grace period; "
                "leaving its resources untouched until process exit"
            )
            return
    _keepalive_stop.set()
    if _telegram_poller is not None:
        _telegram_poller.stop()

    scheduler_thread = None
    if _scheduler_stop is not None:
        _scheduler_stop.set()
        scheduler_thread = getattr(_scheduler_stop, "thread", None)
        if scheduler_thread is not None and scheduler_thread.is_alive():
            # A scan may be in flight. Do not close its database pool underneath
            # it; wait for the bounded REST request/retry cycle to finish first.
            scheduler_thread.join(timeout=35)

    scheduler_still_running = bool(
        scheduler_thread is not None and scheduler_thread.is_alive()
    )
    if scheduler_still_running:
        log.error(
            "scheduler still active after shutdown grace period; leaving database "
            "pool open until process exit to avoid closing connections in use"
        )

    if engine is not None and getattr(engine, "market_stream", None) is not None:
        try:
            engine.market_stream.stop()
        except Exception:
            log.exception("market feed shutdown failed")

    if (not scheduler_still_running and store is not None
            and hasattr(store, "close")):
        try:
            store.close()
        except Exception:
            log.exception("database pool shutdown failed")


app = FastAPI(title="Normal NSE F&O Signal Bot", version="2.0.0", lifespan=lifespan)


@app.get("/")
@app.get("/health")
def health():
    # Liveness remains immediate and never initializes database/provider services.
    return {"ok": True, "time": datetime.now(IST).isoformat(timespec="seconds"), "initialized": _started}


@app.get("/ready")
def readiness():
    """Readiness probe for the Render router: require working config and persistence.

    /health remains a pure liveness endpoint. This endpoint deliberately fails
    closed when the scanner could not authenticate or resolve its fixed universe.
    """
    def unavailable(reason):
        return JSONResponse(status_code=503, content={"ready": False, "reason": reason})

    if not _started or engine is None or store is None:
        return unavailable("application_not_initialized")
    if not config.RUN_SCHEDULER:
        return unavailable("scheduler_disabled")
    if not config.ENABLE_NORMAL:
        return unavailable("all_strategies_disabled")
    if not config.UPSTOX_TOKEN:
        return unavailable("upstox_token_missing")
    if not config.ADMIN_TOKEN:
        return unavailable("admin_token_missing")
    if not config.TELEGRAM_TOKEN or not config.TELEGRAM_CHAT_ID:
        return unavailable("telegram_not_configured")

    scheduler_thread = getattr(_scheduler_stop, "thread", None)
    if _scheduler_stop is None or scheduler_thread is None or not scheduler_thread.is_alive():
        return unavailable("scheduler_not_running")

    poller = _telegram_poller
    poller_thread = getattr(poller, "thread", None) if poller is not None else None
    if poller is None or not bool(getattr(poller, "running", False)) or poller_thread is None or not poller_thread.is_alive():
        return unavailable("telegram_poller_not_running")
    poller_is_leader = bool(getattr(poller, "leader_lock_acquired", False))
    poller_error = str(getattr(poller, "last_error", ""))
    poller_standby = poller_error.startswith("standby: another instance owns Telegram polling")
    poller_conflict = poller_error.startswith("Telegram getUpdates conflict")
    if bool(getattr(poller, "auth_failed", False)):
        return unavailable("telegram_auth_rejected")
    # During Render's rolling deploy, the old instance may retain the singleton
    # lock until the new instance passes its health check. Standby and a 409
    # from that old, pre-lock poller must not deadlock the deployment. Signal
    # delivery is independent of getUpdates; expose the state in diagnostics.
    if not poller_is_leader and not poller_standby:
        return unavailable("telegram_poller_leadership_unavailable")
    if poller_is_leader and poller_conflict:
        return unavailable("telegram_polling_conflict")
    if poller_is_leader:
        last_telegram_success = getattr(poller, "last_success_at", None)
        if not last_telegram_success:
            return unavailable("telegram_not_yet_connected")
        try:
            telegram_success_at = datetime.fromisoformat(last_telegram_success)
            if telegram_success_at.tzinfo is None:
                telegram_success_at = telegram_success_at.replace(tzinfo=IST)
            if datetime.now(IST) - telegram_success_at > timedelta(seconds=90):
                return unavailable("telegram_connection_stale")
        except (TypeError, ValueError):
            return unavailable("telegram_health_timestamp_invalid")

    client = getattr(engine, "client", None)
    if bool(getattr(client, "auth_failed", False)):
        return unavailable("upstox_auth_rejected")

    now = datetime.now(IST)

    def age_seconds(value):
        if not value:
            return None
        try:
            stamp = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=IST)
            return max(0.0, (now - stamp.astimezone(IST)).total_seconds())
        except (TypeError, ValueError, OverflowError):
            return None

    # Check durable storage before scanner-cycle details so readiness reports
    # the infrastructure blocker directly when PostgreSQL is unavailable.
    persistent = getattr(store, "kind", "") == "postgres"
    if config.REQUIRE_PERSISTENT_DB and not persistent:
        return unavailable("persistent_database_required")
    if persistent:
        try:
            store._run("SELECT 1", fetch="one")
        except Exception:
            log.exception("readiness database check failed")
            return unavailable("database_unavailable")

    market_open = (
        now.weekday() < 5
        and time(9, 15) <= now.time() <= time(15, 30)
    )
    # Match the scheduler/engine's candle-boundary clock. The scan triggered
    # at 15:00:06 evaluates the candle that closed at 15:00, so it is still the
    # final eligible entry scan even though wall-clock time is now 15:00:06.
    scan_close_time = floor5(now).time()
    entry_scan_window = (
        now.weekday() < 5
        and config.NORMAL.first_signal <= scan_close_time <= config.NORMAL.last_entry
    )
    # The 15:15 close is also a valid final tracking boundary. Use the same
    # completed-candle clock here to avoid a false readiness failure at 15:15:06.
    active_scan_window = (
        now.weekday() < 5
        and config.NORMAL.first_signal <= scan_close_time <= config.NORMAL.session_end
    )
    scanner_health = {
        "last_cycle_started_at": getattr(engine, "last_cycle_started_at", None),
        "last_cycle_completed_at": getattr(engine, "last_cycle_completed_at", None),
        "last_successful_cycle_at": getattr(engine, "last_successful_cycle_at", None),
        "last_cycle_error": getattr(engine, "last_cycle_error", ""),
        "last_cycle_result": getattr(engine, "last_cycle_result", {}),
        "paused": bool(getattr(engine, "paused", False)),
        "scanner_standby": bool(getattr(engine, "scanner_lease_standby", False)),
    }
    provider_health = {}

    universe = getattr(engine, "uni", None)
    if universe is not None:
        configured_symbols = list(getattr(universe, "configured_symbols", []))
        active_symbols = [
            str(getattr(item, "symbol", "")) for item in getattr(universe, "normal", [])
        ]
        if (
            not bool(getattr(universe, "ready", False))
            or len(configured_symbols) != EXPECTED_UNIVERSE_SIZE
            or len(active_symbols) != EXPECTED_UNIVERSE_SIZE
            or len(set(configured_symbols)) != EXPECTED_UNIVERSE_SIZE
            or set(configured_symbols) != set(active_symbols)
            or "" in active_symbols
        ):
            return unavailable("universe_validation_failed")
        now = datetime.now(IST)
        if (
            now.weekday() < 5
            and now.time() >= time(7, 30)
            and getattr(universe, "built_on", "") != now.strftime("%Y-%m-%d")
        ):
            return unavailable("universe_stale")
    if universe is None:
        # On trading weekdays the master must be resolved before the normal
        # session begins. Before 07:30 and on weekends, no universe is expected.
        now = datetime.now(IST)
        if now.weekday() < 5 and now.time() >= time(7, 30):
            if str(getattr(engine, "last_error", "")).startswith("universe:"):
                return unavailable("universe_load_failed")
            return unavailable("universe_not_initialized")

    if active_scan_window and not scanner_health["scanner_standby"]:
        if not scanner_health["last_cycle_completed_at"]:
            return unavailable("scanner_cycle_not_yet_completed")
        cycle_age = age_seconds(scanner_health["last_cycle_completed_at"])
        if cycle_age is None:
            return unavailable("scanner_cycle_timestamp_invalid")
        if cycle_age > 8 * 60:
            return unavailable("scanner_cycle_stale")
        cycle_duration = _cycle_duration_seconds(
            scanner_health["last_cycle_started_at"],
            scanner_health["last_cycle_completed_at"],
        )
        if cycle_duration is None:
            return unavailable("scanner_cycle_duration_unavailable")
        scanner_health["duration_seconds"] = round(cycle_duration, 2)
        if cycle_duration > config.ENGINE.candle_min * 60:
            return unavailable("scanner_cycle_over_budget")
        if scanner_health["last_cycle_error"]:
            return unavailable("scanner_cycle_failed")

        normal_result = (scanner_health["last_cycle_result"] or {}).get("normal", {})
        if not isinstance(normal_result, dict):
            return unavailable("scanner_result_invalid")

        if entry_scan_window:
            successful_age = age_seconds(scanner_health["last_successful_cycle_at"])
            if successful_age is None or successful_age > 8 * 60:
                return unavailable("scanner_has_no_recent_successful_cycle")
            try:
                expected = int(normal_result.get("symbols") or 0)
                loaded = int(normal_result.get("loaded") or 0)
                fresh = int(normal_result.get("fresh") or 0)
            except (AttributeError, TypeError, ValueError):
                return unavailable("scanner_result_invalid")
            if expected != EXPECTED_UNIVERSE_SIZE:
                return unavailable("scanner_symbol_count_mismatch")
            minimum_loaded = max(1, int(expected * 0.90))
            if loaded < minimum_loaded:
                return unavailable("scanner_data_incomplete")
            if fresh < minimum_loaded:
                return unavailable("scanner_fresh_data_incomplete")

            try:
                provider_health = client.diagnostics() if hasattr(client, "diagnostics") else {}
            except Exception:
                log.exception("readiness Upstox diagnostics failed")
                return unavailable("upstox_diagnostics_unavailable")
            if not isinstance(provider_health, dict):
                return unavailable("upstox_diagnostics_invalid")
            disabled_optional = set(provider_health.get("optional_data_disabled") or [])
            if config.OPTION_LIQUIDITY_CHECKS and "full_quotes" in disabled_optional:
                return unavailable("option_quote_endpoint_unavailable")
            provider_success = provider_health.get("last_success_at") or getattr(client, "last_success_at", None)
            provider_age = age_seconds(provider_success)
            if provider_age is None or provider_age > 8 * 60:
                return unavailable("upstox_rest_data_stale")
        else:
            # After the last entry time, a legitimate cycle may only track
            # existing signals/armed setups—or be idle when there is nothing
            # left to track. Do not demand a fresh 150-symbol entry scan.
            scope = normal_result.get("scope")
            if scope not in ("tracking", "idle"):
                return unavailable("scanner_tracking_cycle_invalid")
            if scope == "tracking":
                try:
                    expected = int(normal_result.get("symbols") or 0)
                    loaded = int(normal_result.get("loaded") or 0)
                    fresh = int(normal_result.get("fresh") or 0)
                except (AttributeError, TypeError, ValueError):
                    return unavailable("scanner_result_invalid")
                minimum_loaded = max(1, int(expected * 0.90))
                if expected <= 0 or loaded < minimum_loaded or fresh < minimum_loaded:
                    return unavailable("scanner_tracking_data_incomplete")
    feed_health = None
    if market_open and config.UPSTOX_STREAM_ENABLED:
        feed = getattr(engine, "market_stream", None)
        if feed is not None and hasattr(feed, "diagnostics"):
            try:
                feed_health = feed.diagnostics()
            except Exception:
                log.exception("readiness market-feed diagnostics failed")
                feed_health = {"connected": False, "error": "diagnostics_unavailable"}
        else:
            feed_health = {"connected": False, "error": "feed_not_started"}
        if not isinstance(feed_health, dict):
            feed_health = {"connected": False, "error": "invalid_diagnostics"}
        feed_healthy = bool(feed_health.get("connected") and feed_health.get("thread_alive"))
        feed_healthy = feed_healthy and int(feed_health.get("subscribed_symbols") or 0) >= EXPECTED_UNIVERSE_SIZE
        feed_age = feed_health.get("last_quote_age_sec")
        feed_healthy = feed_healthy and feed_age is not None and feed_age <= 120
        feed_health["degraded"] = not feed_healthy
        # Completed REST candles drive all signal decisions. The stream is a
        # supplemental quote/tracking channel and must not block service
        # readiness unless an operator explicitly marks it as required.
        if not feed_healthy and config.UPSTOX_STREAM_REQUIRED:
            return unavailable("market_feed_degraded")

    return {
        "ready": True,
        "initialized": True,
        "scheduler": {"enabled": True, "running": True},
        "scanner": {
            "last_cycle_started_at": scanner_health["last_cycle_started_at"],
            "last_cycle_completed_at": scanner_health["last_cycle_completed_at"],
            "last_successful_cycle_at": scanner_health["last_successful_cycle_at"],
            "last_cycle_error": scanner_health["last_cycle_error"],
            "duration_seconds": scanner_health.get("duration_seconds"),
            "last_cycle_result": scanner_health["last_cycle_result"],
            "paused": scanner_health["paused"],
            "standby_during_rolling_deploy": scanner_health["scanner_standby"],
            "strategy_enabled": True,
        },
        "upstox": {
            "token_configured": bool(config.UPSTOX_TOKEN),
            "token_source": config.UPSTOX_TOKEN_SOURCE,
            "auth_failed": bool(getattr(client, "auth_failed", False)),
            "auth_status": getattr(client, "auth_status", None),
            "last_success_at": (
                provider_health.get("last_success_at")
                or getattr(client, "last_success_at", None)
            ),
        },
        "market_feed": feed_health,
        "telegram": {
            "credentials_configured": True,
            "poller_running": True,
            "leader": poller_is_leader,
            "state": "leader" if poller_is_leader else "standby",
            "last_error": poller_error or None,
            "auth_failed": bool(getattr(poller, "auth_failed", False)),
            "last_success_at": getattr(poller, "last_success_at", None),
        },
        "universe": {
            "validated": universe is not None,
            "configured_symbols": len(getattr(universe, "configured_symbols", [])) if universe else 0,
            "validated_symbols": len(getattr(universe, "normal", [])) if universe else 0,
            "expected_symbols": EXPECTED_UNIVERSE_SIZE,
        },
        "database": {"kind": getattr(store, "kind", "unknown"), "persistent": persistent},
    }


@app.get("/status")
def status(request: Request):
    candidate, error = _require_engine()
    if error:
        return error
    if not _auth(request):
        return JSONResponse(status_code=401, content={"error": "unauthorized"})
    result = candidate.status()
    if hasattr(candidate.client, "diagnostics"):
        result["upstox"] = candidate.client.diagnostics()
    if getattr(candidate, "market_stream", None) is not None:
        result["market_feed"] = candidate.market_stream.diagnostics()
    result["paused"] = bool(getattr(candidate, "paused", False))
    result["telegram_polling"] = bool(_telegram_poller and _telegram_poller.running)
    result["database"] = {"kind": store.kind, "persistent": store.kind == "postgres"}
    return jsonable_encoder(result)


@app.get("/diag")
@app.get("/diagnostics")
def diagnostics(request: Request):
    candidate, error = _require_engine()
    if error:
        return error
    if not _auth(request):
        return JSONResponse(status_code=401, content={"error": "unauthorized"})
    return jsonable_encoder(candidate.diag_json())


@app.get("/signals")
def signals(request: Request, limit: int = 20):
    if not _auth(request):
        return JSONResponse(status_code=401, content={"error": "unauthorized"})
    _, error = _require_engine()
    if error:
        return error
    return jsonable_encoder(_recent_signals(limit))


@app.get("/stats")
def stats(request: Request, days: int = 30, detailed: bool = False):
    candidate, error = _require_engine()
    if error:
        return error
    if not _auth(request):
        return JSONResponse(status_code=401, content={"error": "unauthorized"})
    days = max(1, min(365, days))
    since = (datetime.now(IST) - timedelta(days=days)).date()
    if detailed:
        return jsonable_encoder(candidate.store.performance_report(since))
    rows = candidate.store.stats(since)
    for row in rows:
        row["win_rate_pct"] = round(100 * row["wins"] / row["closed"], 1) if row["closed"] else None
        row["avg_r"] = round(row["sum_r"] / row["closed"], 3) if row["closed"] else None
        row["expectancy_r"] = row["avg_r"]
    return jsonable_encoder(rows)


@app.get("/symbols")
def symbols():
    if engine is None or engine.uni is None:
        return {"ready": False, "configured_symbols": 0, "validated_symbols": 0, "active_symbols": []}
    items = engine.uni.normal
    configured = list(engine.uni.configured_symbols)
    active = {item.symbol for item in items}
    duplicates = sorted({symbol for symbol in configured if configured.count(symbol) > 1})
    missing = sorted(set(configured) - active)
    return {
        "ready": bool(getattr(engine.uni, "ready", False)) and len(configured) == 150 and len(items) == 150 and not duplicates and not missing,
        "configured_symbols": len(configured),
        "configured_symbol_list": configured,
        "validated_symbols": len(items),
        "missing_symbols": missing,
        "invalid_symbols": engine.uni.dropped,
        "duplicate_symbols": duplicates,
        "validation_errors": getattr(engine.uni, "validation_errors", []),
        "active_symbols": [{"symbol": item.symbol, "instrument_key": item.key, "is_index": item.is_index} for item in items],
    }


@app.get("/config")
def config_view():
    return _safe_config()


@app.post("/pause")
def pause(request: Request):
    candidate, error = _require_engine()
    if error:
        return error
    if not _auth(request):
        return JSONResponse(status_code=401, content={"error": "unauthorized"})
    candidate.paused = True
    from .telegram_polling import set_persistent_state
    set_persistent_state(candidate.store, "paused", True)
    return {"ok": True, "paused": True}


@app.post("/resume")
def resume(request: Request):
    candidate, error = _require_engine()
    if error:
        return error
    if not _auth(request):
        return JSONResponse(status_code=401, content={"error": "unauthorized"})
    candidate.paused = False
    from .telegram_polling import set_persistent_state
    set_persistent_state(candidate.store, "paused", False)
    return {"ok": True, "paused": False}


@app.get("/force")
def force(request: Request, module: str = "all"):
    candidate, error = _require_engine()
    if error:
        return error
    if not _auth(request):
        return JSONResponse(status_code=401, content={"error": "unauthorized"})
    if module not in ("all", "normal"):
        return JSONResponse(status_code=400, content={"error": "module must be all or normal"})

    def run():
        result = candidate.run_boundary(datetime.now(IST), only=None if module == "all" else module, force=True)
        log.info("forced run: %s", {name: data.get("signals") for name, data in result.items() if isinstance(data, dict)})

    threading.Thread(target=run, name="forced-scan", daemon=True).start()
    return {"started": True, "module": module, "note": "results in Telegram and /diagnostics"}


@app.get("/test-telegram")
def test_telegram(request: Request):
    _, error = _require_engine()
    if error:
        return error
    if not _auth(request):
        return JSONResponse(status_code=401, content={"error": "unauthorized"})
    return {"sent": send("<b>Telegram test OK</b>")}
