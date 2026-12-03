"""Telegram sender + alert formatter (HTML, every detail bold)."""
import html
import logging
import threading
import time
from typing import Optional

import pandas as pd
import requests

from .common import Signal
from .config import DRY_RUN, TELEGRAM_CHAT_ID, TELEGRAM_TOKEN

log = logging.getLogger("telegram")
_lock = threading.Lock()
_delivery_lock = threading.Lock()
_last = [0.0]


def _b(x) -> str:
    return f"<b>{html.escape(str(x))}</b>"


def fmt_price(x: float) -> str:
    return f"{x:,.2f}"


def format_signal(sig: Signal) -> str:
    is_call = sig.side == "LONG"
    dot = "🟢" if is_call else "🔴"
    label = "CALL (CE)" if is_call else "PUT (PE)"
    risk = sig.risk
    rr1 = abs(sig.tp1 - sig.entry) / risk if risk else 0
    rr2 = abs(sig.tp2 - sig.entry) / risk if risk else 0
    close_time = (sig.bar_ts + pd.Timedelta(minutes=5)).strftime("%H:%M")
    lines = [
        f"{dot} {_b(sig.symbol)} · {_b(label)}",
        _b(f"5m candle closed {close_time} IST"),
        _b(f"Entry {fmt_price(sig.entry)}"),
        _b(f"Stop loss {fmt_price(sig.sl)} · {risk / sig.entry * 100:.2f}% risk"),
        _b(f"Target 1 {fmt_price(sig.tp1)} ({rr1:.1f}R) · Target 2 {fmt_price(sig.tp2)} ({rr2:.1f}R)"),
        _b("ATR-based levels · signal only, manual execution"),
    ]
    if sig.option:
        option = sig.option
        premium = f" · LTP {fmt_price(option['ltp'])}" if option.get("ltp") else ""
        depth = ""
        if option.get("bid") and option.get("ask"):
            depth = f" · Bid/Ask {fmt_price(option['bid'])}/{fmt_price(option['ask'])}"
        spread = f" · Spread {option['spread_pct']:.2f}%" if option.get("spread_pct") is not None else ""
        liquidity = ""
        if option.get("volume") is not None or option.get("oi") is not None:
            liquidity = f" · Vol {option.get('volume', 'n/a')} · OI {option.get('oi', 'n/a')}"
        lines.append(_b(f"Option {option['tsym']} · lot {option['lot']}{premium}{depth}{spread}{liquidity}"))
        selection = option.get("selection_status")
        if selection:
            lines.append(_b(f"Strike selection: {selection}"))
        basis = option.get("atm_reference")
        if basis:
            lines.append(_b(f"ATM reference: {basis}"))
    lines.append(_b("Conditions: " + " | ".join(sig.reasons)))
    if sig.forced:
        lines.append(_b("FORCED TEST"))
    return "\n".join(lines)

def _send_payload_serial(payload: dict, signal_label=None) -> bool:
    """Send one Telegram message with bounded retry and the shared chat limiter."""
    if DRY_RUN or not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        log.info("[telegram %s]\n%s", "dry-run" if DRY_RUN else "not configured", payload.get("text", ""))
        return DRY_RUN
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    for attempt in range(4):
        with _lock:  # Telegram: approximately 1 message/second per chat.
            wait = 1.1 - (time.monotonic() - _last[0])
            if wait > 0: time.sleep(wait)
            _last[0] = time.monotonic()
        try:
            r = requests.post(url, json=payload, timeout=15)
            if r.status_code == 200:
                try: body = r.json()
                except (ValueError, TypeError):
                    log.error("telegram returned HTTP 200 with an unreadable response"); return False
                if not isinstance(body, dict) or body.get("ok") is not True:
                    error_code = body.get("error_code") if isinstance(body, dict) else None
                    log.error("telegram API rejected message despite HTTP 200 (error_code=%s)", error_code); return False
                message_id = (body.get("result") or {}).get("message_id")
                log.info("telegram delivered message_id=%s signal_group=%s", message_id, signal_label)
                return True
            if r.status_code == 429:
                try:
                    body = r.json(); parameters = body.get("parameters", {}) if isinstance(body, dict) else {}
                    retry_after = float(parameters.get("retry_after", 3))
                except (ValueError, TypeError, AttributeError): retry_after = 3.0
                if not (retry_after > 0 and retry_after < float("inf")): retry_after = 3.0
                time.sleep(max(1.0, min(30.0, retry_after)) + 0.5); continue
            log.error("telegram request returned HTTP %s", r.status_code)
            if r.status_code in (400, 401, 403, 404): return False
            if r.status_code in (408, 425) or 500 <= r.status_code <= 599:
                if attempt < 3: time.sleep(min(8.0, 1.0 * (2 ** attempt)))
                continue
            return False
        except requests.RequestException as exc:
            log.error("telegram request failed (%s)", type(exc).__name__)
            time.sleep(2 * (attempt + 1))
    return False

def _send_payload(payload: dict, signal_label=None) -> bool:
    # Serialize all sender threads as well as applying the 1 msg/s chat pacing.
    with _delivery_lock:
        return _send_payload_serial(payload, signal_label)

def _feedback_row(signal_id: int) -> list:
    return [
        {"text": "👍 Good", "callback_data": f"fb:{int(signal_id)}:GOOD"},
        {"text": "👎 Bad", "callback_data": f"fb:{int(signal_id)}:BAD"},
        {"text": "⏰ Late", "callback_data": f"fb:{int(signal_id)}:LATE"},
        {"text": "🚫 Fake", "callback_data": f"fb:{int(signal_id)}:FAKE"},
        {"text": "⏭ Skip", "callback_data": f"fb:{int(signal_id)}:SKIP"},
    ]

def send(text: str, silent: bool = False, signal_id: Optional[int] = None) -> bool:
    payload = {"chat_id": TELEGRAM_CHAT_ID, "text": text, "parse_mode": "HTML",
               "disable_web_page_preview": True, "disable_notification": silent}
    if signal_id is not None: payload["reply_markup"] = {"inline_keyboard": [_feedback_row(signal_id)]}
    return _send_payload(payload, signal_label=signal_id)

def _batch_groups(items, max_items: int = 8, max_chars: int = 3500):
    """Split alerts into Telegram-safe messages with per-signal feedback rows."""
    groups, current = [], []
    separator = "\n\n────────────\n\n"
    current_chars = len("<b>Signal batch</b>\n\n")
    for item in items:
        body = str(item.get("text") or "")
        added = len(body) + (len(separator) if current else 0)
        if current and (len(current) >= max_items or current_chars + added > max_chars):
            groups.append(current); current = []; current_chars = len("<b>Signal batch</b>\n\n"); added = len(body)
        current.append({**item, "text": body}); current_chars += added
    if current: groups.append(current)
    return groups

def send_batch(items: list) -> list:
    """Send alerts in groups; return an individual delivery result per signal."""
    items = list(items or [])
    if not items: return []
    if DRY_RUN or not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        for item in items:
            log.info("[telegram %s]\n%s", "dry-run" if DRY_RUN else "not configured", item.get("text", ""))
        return [bool(DRY_RUN)] * len(items)
    results = []; separator = "\n\n────────────\n\n"
    for group in _batch_groups(items):
        body = separator.join(item["text"] for item in group)
        keyboard = [_feedback_row(item["signal_id"]) for item in group if item.get("signal_id") is not None]
        payload = {"chat_id": TELEGRAM_CHAT_ID, "text": body, "parse_mode": "HTML",
                   "disable_web_page_preview": True, "disable_notification": False}
        if keyboard: payload["reply_markup"] = {"inline_keyboard": keyboard}
        label = ",".join(str(item.get("signal_id")) for item in group if item.get("signal_id") is not None)
        ok = _send_payload(payload, signal_label=label); results.extend([ok] * len(group))
    return results
