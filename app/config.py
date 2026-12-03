"""All settings and every strict threshold live here.

Every number can be overridden with an environment variable of the same name
(upper-case), so thresholds can be tuned on Render without touching code.
"""
import os
from dataclasses import dataclass
from datetime import time, timedelta, timezone

IST = timezone(timedelta(hours=5, minutes=30))


def _env(name, default):
    v = os.getenv(name)
    return default if v is None or v == "" else v


def _f(name, default):
    return float(_env(name, default))


def _i(name, default):
    return int(float(_env(name, default)))


def _b(name, default):
    return str(_env(name, default)).strip().lower() in ("1", "true", "yes", "on")


def _t(name, default):
    h, m = str(_env(name, default)).split(":")
    return time(int(h), int(m))


def _pair(name, default):
    a, b = str(_env(name, default)).split(",")
    return float(a), float(b)


# --------------------------------------------------------------------------- #
# Secrets / infrastructure
# --------------------------------------------------------------------------- #
# Prefer the dedicated long-lived read-only Analytics Token. Keep the old variable
# as a backwards-compatible fallback so existing deployments do not break.
UPSTOX_ANALYTICS_TOKEN = _env("UPSTOX_ANALYTICS_TOKEN", "").strip()
UPSTOX_LEGACY_ACCESS_TOKEN = _env("UPSTOX_ACCESS_TOKEN", "").strip()
UPSTOX_TOKEN = UPSTOX_ANALYTICS_TOKEN or UPSTOX_LEGACY_ACCESS_TOKEN
UPSTOX_TOKEN_SOURCE = (
    "analytics_token" if UPSTOX_ANALYTICS_TOKEN
    else "legacy_access_token" if UPSTOX_LEGACY_ACCESS_TOKEN
    else "missing"
)
TELEGRAM_TOKEN = _env("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = _env("TELEGRAM_CHAT_ID", "")
DATABASE_URL = _env("NEON_DATABASE_URL", _env("DATABASE_URL", ""))  # Neon PostgreSQL; DATABASE_URL remains a compatibility alias
REQUIRE_PERSISTENT_DB = _b("REQUIRE_PERSISTENT_DB", "1")
ADMIN_TOKEN = _env("ADMIN_TOKEN", "").strip()            # required for /force /stats /diag; fail closed
KEEPALIVE = _b("KEEPALIVE", "1")                         # self-ping so the free dyno stays awake
RUN_SCHEDULER = _b("RUN_SCHEDULER", "1")
UPSTOX_STREAM_ENABLED = _b("UPSTOX_STREAM_ENABLED", "1")
# The signal engine consumes completed REST candles. WebSocket quotes are
# supplemental; require them for readiness only when explicitly configured.
UPSTOX_STREAM_REQUIRED = _b("UPSTOX_STREAM_REQUIRED", "0")
DRY_RUN = _b("DRY_RUN", "0")                             # 1 = log signals, do not send Telegram
TRAINING_COST_R = max(0.0, _f("TRAINING_COST_R", 0.0))  # configured round-trip cost expressed in underlying R
ENTRY_TRAINING_ENABLED = _b("ENTRY_TRAINING_ENABLED", "1")  # multi-session entry-quality research; never gates signals

# The production bot runs the Normal signal module only.
ENABLE_NORMAL = _b("ENABLE_NORMAL", "1")


# --------------------------------------------------------------------------- #
# Engine
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Engine:
    candle_min: int = 5
    warm_sessions: int = 6                 # prior sessions kept for indicator warm-up
    fetch_delay_sec: int = _i("FETCH_DELAY_SEC", 6)   # wait after candle close before fetching
    stale_max_bars: int = _i("STALE_MAX_BARS", 1)     # signal bar must be newest or 1 bar old
    # Bound I/O concurrency for Render's small memory footprint. Upstox pacing
    # (15 req/s by default) is the throughput ceiling; 24 threads added memory
    # and socket overhead without increasing the allowed request rate.
    workers: int = max(8, min(16, _i("WORKERS", 16)))
    retry_passes: int = 1
    # Six warm sessions (~450 5m bars) plus today's bars fit within this bound.
    max_bars_kept: int = 600
    # Upstox standard limits: 50/s, 500/min, 2000/30min. We stay well below.
    rate_per_sec: int = _i("RATE_PER_SEC", 15)
    rate_per_min: int = _i("RATE_PER_MIN", 450)
    rate_per_30min: int = _i("RATE_PER_30MIN", 1800)
    prewarm_nse: time = _t("PREWARM_NSE", "08:40")
    heartbeat_min: int = _i("HEARTBEAT_MIN", 60)      # 0 disables diagnostics heartbeat
    eod_summary: bool = _b("EOD_SUMMARY", "1")


ENGINE = Engine()


# --------------------------------------------------------------------------- #
# Shared indicator parameters
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Ind:
    ema_fast: int = 9
    ema_slow: int = 21
    rsi_n: int = 14
    adx_n: int = 14
    atr_n: int = 14


IND = Ind()


# --------------------------------------------------------------------------- #
# Single NSE CALL/PUT strategy
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class NormalCfg:
    first_signal: time = _t("N_FIRST_SIGNAL", "09:20")
    last_entry: time = _t("N_LAST_ENTRY", "15:00")
    session_end: time = _t("N_SESSION_END", "15:15")
    # ADX 20 is the current approved hard floor; stale Render values cannot weaken it.
    # Operators may still raise N_ADX_MIN above 20.
    adx_min: float = max(20.0, _f("N_ADX_MIN", 20))
    # Six binary indicator conditions (2 points each): early candidate at 6/12,
    # confirmed Telegram signal at 8/12. Legacy N_SCORE_MIN is intentionally ignored.
    early_score_min: int = max(0, min(12, _i("N_EARLY_SCORE_GATE", 6)))
    score_min: int = max(early_score_min, min(12, _i("N_SCORE_GATE", 8)))
    candidate_expiry_bars: int = 2
    sl_atr: float = _f("N_SL_ATR", 1.2)
    tp1_r: float = _f("N_TP1_R", 1.5)
    tp2_r: float = _f("N_TP2_R", 2.0)
    # Persisted state machine plus DB last-signal check enforce four completed bars.
    cooldown_bars: int = 4
    # Entry-quality gates (anti-chop / anti-exhaustion). They only REMOVE weak
    # signals. DEFAULT OFF: they are heuristics until proven on your own history
    # (python -m scripts.build_training_set prints per-gate results). Enable with
    # N_QUALITY_GATES=1 and neutralise a harmful gate by setting its threshold to
    # an extreme (e.g. N_Q_RSI_LONG_MAX=100, N_Q_MAX_VWAP_ATR=99).
    quality_gates: bool = _b("N_QUALITY_GATES", "0")
    q_rsi_long_max: float = _f("N_Q_RSI_LONG_MAX", 76)      # CALL not after RSI is already stretched
    q_rsi_short_min: float = _f("N_Q_RSI_SHORT_MIN", 24)    # PUT not after RSI is already stretched
    q_max_vwap_atr: float = _f("N_Q_MAX_VWAP_ATR", 2.5)     # max distance from VWAP in ATR
    q_max_crosses20: int = _i("N_Q_MAX_CROSSES20", 3)       # EMA9/21 flips in 20 bars => chop
    q_min_di_spread: float = _f("N_Q_MIN_DI_SPREAD", 4.0)   # |+DI - -DI| floor
    q_adx_fade: float = _f("N_Q_ADX_FADE", 1.5)             # ADX drop vs 2 bars ago ...
    q_adx_fade_below: float = _f("N_Q_ADX_FADE_BELOW", 25)  # ... blocks only while ADX is below this
    q_max_range_atr: float = _f("N_Q_MAX_RANGE_ATR", 2.5)   # exhaustion bar (range in ATR)
    # STRICT mode (default ON): pullback-resume entry with a swing (low-to-low)
    # stop. It only removes signals relative to the 8/12 rules. N_STRICT=0
    # restores the previous behaviour. Thresholds are unproven until backtested.
    strict: bool = _b("N_STRICT", "1")
    s_first_signal: time = _t("N_S_FIRST_SIGNAL", "09:30")
    s_last_entry: time = _t("N_S_LAST_ENTRY", "14:30")
    s_adx_min: float = _f("N_S_ADX_MIN", 22)
    s_rvol_min: float = _f("N_S_RVOL_MIN", 1.2)             # signal bar volume vs normal
    s_pullback_bars: int = max(2, _i("N_S_PULLBACK_BARS", 4))
    s_touch_atr: float = _f("N_S_TOUCH_ATR", 0.15)          # how near EMA9 the pullback must come
    s_hold_atr: float = _f("N_S_HOLD_ATR", 0.25)            # allowed close beyond EMA21
    s_close_pos: float = _f("N_S_CLOSE_POS", 0.65)
    s_body_frac: float = _f("N_S_BODY_FRAC", 0.50)
    s_max_ext_atr: float = _f("N_S_MAX_EXT_ATR", 0.80)      # no chasing: close vs EMA9
    s_sl_buffer_atr: float = _f("N_S_SL_BUFFER_ATR", 0.10)
    s_sl_min_atr: float = _f("N_S_SL_MIN_ATR", 0.70)        # noise floor: tighter stops are widened
    s_sl_max_atr: float = _f("N_S_SL_MAX_ATR", 1.20)        # wider structure stop => no trade
    daily_cap: int = _i("N_DAILY_CAP", 1000)
    per_cycle_top: int = _i("N_PER_CYCLE_TOP", 1000)


NORMAL = NormalCfg()


OPTION_MIN_DAYS = _i("OPTION_MIN_DAYS", 1)
# Option LTP is display-only. Keep it off by default because some valid
# candle-data tokens receive 401 from the optional v2 quote endpoint.
# Set OPTION_QUOTE=1 only after verifying quote-endpoint access for the token.
OPTION_QUOTE = _b("OPTION_QUOTE", "0")
# Full option quote snapshots support descriptive tracking. Strict liquidity
# validation is optional and disabled by default; when enabled it fails closed.
OPTION_MARKET_SNAPSHOT = _b("OPTION_MARKET_SNAPSHOT", "1")
OPTION_LIQUIDITY_CHECKS = _b("OPTION_LIQUIDITY_CHECKS", "0")
OPTION_MIN_VOLUME = _i("OPTION_MIN_VOLUME", 100)
OPTION_MIN_OI = _i("OPTION_MIN_OI", 500)
OPTION_MAX_SPREAD_PCT = _f("OPTION_MAX_SPREAD_PCT", 3.0)
OPTION_MAX_QUOTE_AGE_SEC = _i("OPTION_MAX_QUOTE_AGE_SEC", 20)
# Descriptive option-premium tracking only; it never gates or changes signals.
OPTION_PREMIUM_TRACKING = _b("OPTION_PREMIUM_TRACKING", "1")
# User-configured estimates; both default to zero and are never called actual charges.
OPTION_EST_ROUND_TRIP_FEE_PCT = max(0.0, _f("OPTION_EST_ROUND_TRIP_FEE_PCT", 0.0))
OPTION_EST_SLIPPAGE_BPS_PER_SIDE = max(0.0, _f("OPTION_EST_SLIPPAGE_BPS_PER_SIDE", 0.0))


# --------------------------------------------------------------------------- #
# One-day PnL reporting and the trainable entry-quality model
# --------------------------------------------------------------------------- #
# Rupee conversion of R: capital * risk_pct = rupees risked per signal (1R).
PNL_CAPITAL = max(0.0, _f("PNL_CAPITAL", 0))
PNL_RISK_PCT = max(0.0, min(0.05, _f("PNL_RISK_PCT", 0.005)))
# off | shadow | on. shadow logs P(win) on each signal and never blocks.
ML_GATE_MODE = str(_env("ML_GATE_MODE", "shadow")).strip().lower()
ML_MODEL_PATH = _env("ML_MODEL_PATH", "models/ml_model.json")  # optional committed model file
