"""Telegram long-polling command handler with feedback and offline training controls."""
import csv
import io
import json
import logging
import threading
import uuid
from datetime import datetime, timedelta

import requests

from .config import IST, TELEGRAM_CHAT_ID, TELEGRAM_TOKEN
from .telegram import send

log = logging.getLogger("telegram.polling")


def _classify_telegram_conflict(description):
    """Return a safe conflict category without logging Telegram response data."""
    message = str(description or "").lower()
    if "webhook" in message:
        return "webhook_configured"
    if "terminated by other getupdates" in message or "other getupdates" in message:
        return "another_getupdates_consumer"
    return "unknown_conflict"


EXPORT_FIELDS = [
    "id", "module", "symbol", "bar_ts", "side", "score", "trig", "status", "first_hit",
    "gross_r", "net_r", "mfe_r", "mae_r", "bars_held", "bars_to_tp1", "bars_to_tp2", "option_tracking",
    "actual_option_costs", "auto_label", "user_label", "snapshot",
]


def build_training_export_csv(rows):
    """Serialize training outcomes with the module and underlying symbol identity."""
    output = io.StringIO()
    writer = csv.DictWriter(output, fieldnames=EXPORT_FIELDS, extrasaction="ignore")
    writer.writeheader()
    for row in rows:
        export_row = dict(row)
        for field in ("snapshot", "option_tracking", "actual_option_costs"):
            export_row[field] = json.dumps(row.get(field) or {}, separators=(",", ":"))
        writer.writerow(export_row)
    return output.getvalue()


def _memory_state(store):
    if not hasattr(store, "_bot_state"):
        store._bot_state = {}
    return store._bot_state


def _ensure_state_table(store):
    if getattr(store, "kind", "") == "postgres":
        store._run("""CREATE TABLE IF NOT EXISTS bot_state (
            key TEXT PRIMARY KEY, value JSONB NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now())""")


def get_persistent_state(store, key, default=None):
    _ensure_state_table(store)
    if getattr(store, "kind", "") == "postgres":
        row = store._run("SELECT value FROM bot_state WHERE key=%s", (key,), "one")
        if not row:
            return default
        value = row[0]
        return json.loads(value) if isinstance(value, str) else value
    return _memory_state(store).get(key, default)



def save_training_proposal(store, proposal):
    """Persist proposal history and maintain a latest-proposal pointer."""
    history = get_persistent_state(store, "training_proposals", [])
    history = [item for item in history if str(item.get("id")) != str(proposal.get("id"))]
    history.append(proposal)
    set_persistent_state(store, "training_proposals", history[-100:])
    set_persistent_state(store, "training_proposal", proposal)


def find_training_proposal(store, proposal_id):
    history = get_persistent_state(store, "training_proposals", [])
    for proposal in history:
        if str(proposal.get("id")) == str(proposal_id):
            return proposal
    latest = get_persistent_state(store, "training_proposal", None)
    if latest and str(latest.get("id")) == str(proposal_id):
        return latest
    return None

def set_persistent_state(store, key, value):
    _ensure_state_table(store)
    if getattr(store, "kind", "") == "postgres":
        store._run("""INSERT INTO bot_state (key,value,updated_at) VALUES (%s,%s::jsonb,now())
            ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value,updated_at=now()""",
            (key, json.dumps(value)))
    else:
        _memory_state(store)[key] = value


class TelegramPoller:
    """Single Telegram getUpdates consumer coordinated by a DB-backed lease."""

    def __init__(self, engine, store, token=None, chat_id=None):
        self.engine, self.store = engine, store
        self.token = token if token is not None else TELEGRAM_TOKEN
        self.chat_id = str(chat_id if chat_id is not None else TELEGRAM_CHAT_ID)
        self.stop_event = threading.Event()
        self.thread = None
        self.offset = int(get_persistent_state(store, "telegram_update_offset", 0) or 0)
        self.running = False
        self.auth_failed = False
        self.last_success_at = None
        self.last_error = ""
        self.leader_lock_acquired = False
        self._lease_owner = uuid.uuid4().hex
        self._lease_table_ready = False
        self._lease_ttl_seconds = 90

    def start(self):
        if not self.token or not self.chat_id or self.thread is not None:
            return
        self.running = True
        self.thread = threading.Thread(target=self._loop, name="telegram-polling", daemon=True)
        self.thread.start()

    def _ensure_lease_table(self):
        """Create the lease table once; lease operations are transaction-safe on PgBouncer."""
        if self._lease_table_ready or getattr(self.store, "kind", "") != "postgres":
            return
        self.store._run("""CREATE TABLE IF NOT EXISTS telegram_polling_leases (
            lease_key TEXT PRIMARY KEY,
            owner_token TEXT NOT NULL,
            lease_until TIMESTAMPTZ NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )""")
        self._lease_table_ready = True

    def _acquire_leader_lock(self):
        """Atomically acquire a short DB lease; works with direct and pooled PostgreSQL URLs."""
        if getattr(self.store, "kind", "") != "postgres":
            self.leader_lock_acquired = True
            return True
        self._ensure_lease_table()
        row = self.store._run(
            """INSERT INTO telegram_polling_leases
                   (lease_key, owner_token, lease_until, updated_at)
               VALUES (%s, %s, now() + (%s * interval '1 second'), now())
               ON CONFLICT (lease_key) DO UPDATE
                   SET owner_token=EXCLUDED.owner_token,
                       lease_until=EXCLUDED.lease_until,
                       updated_at=now()
                 WHERE telegram_polling_leases.lease_until <= now()
               RETURNING owner_token""",
            ("telegram_getupdates", self._lease_owner, self._lease_ttl_seconds),
            "one",
        )
        acquired = bool(row and row[0] == self._lease_owner)
        self.leader_lock_acquired = acquired
        if acquired:
            log.info("Telegram polling leader lease acquired")
        return acquired

    def _renew_leader_lock(self):
        """Renew only while this process still owns an unexpired lease."""
        if getattr(self.store, "kind", "") != "postgres":
            return True
        row = self.store._run(
            """UPDATE telegram_polling_leases
                  SET lease_until=now() + (%s * interval '1 second'), updated_at=now()
                WHERE lease_key=%s AND owner_token=%s AND lease_until > now()
                RETURNING owner_token""",
            (self._lease_ttl_seconds, "telegram_getupdates", self._lease_owner),
            "one",
        )
        return bool(row and row[0] == self._lease_owner)

    def _release_leader_lock(self):
        """Release only this instance's lease; safe if ownership has moved."""
        was_leader = self.leader_lock_acquired
        self.leader_lock_acquired = False
        if not was_leader or getattr(self.store, "kind", "") != "postgres":
            return
        try:
            self.store._run(
                "DELETE FROM telegram_polling_leases WHERE lease_key=%s AND owner_token=%s",
                ("telegram_getupdates", self._lease_owner),
            )
        except Exception as exc:
            # The lease expires automatically if the process cannot release it.
            log.warning("Telegram leader lease release failed (%s); it will expire",
                        type(exc).__name__)

    def stop(self):
        self.stop_event.set()
        if self.thread and self.thread.is_alive():
            # getUpdates may block for 25s; let _loop's finally release the
            # session lock only after the request thread has actually stopped.
            self.thread.join(timeout=40)
        if self.thread is None or not self.thread.is_alive():
            self._release_leader_lock()
            self.running = False

    def _api(self, method):
        return f"https://api.telegram.org/bot{self.token}/{method}"

    def _loop(self):
        delay = 1.0
        try:
            while not self.stop_event.is_set():
                try:
                    if not self.leader_lock_acquired:
                        if not self._acquire_leader_lock():
                            self.last_error = "standby: another instance owns Telegram polling"
                            self.stop_event.wait(5.0)
                            continue
                    elif not self._renew_leader_lock():
                        self.leader_lock_acquired = False
                        self.last_error = "standby: another instance owns Telegram polling (lease lost)"
                        log.warning("Telegram polling lease lost; stopping getUpdates attempts")
                        self.stop_event.wait(5.0)
                        continue
                    response = requests.get(self._api("getUpdates"), params={
                        "offset": self.offset, "timeout": 25,
                        "allowed_updates": json.dumps(["message", "callback_query"])}, timeout=35)
                    if response.status_code in (401, 403):
                        self.auth_failed = True
                        self.last_error = f"Telegram authentication rejected ({response.status_code})"
                        log.error("%s", self.last_error)
                        self.stop_event.wait(60)
                        continue
                    if response.status_code == 409:
                        try:
                            conflict_payload = response.json()
                            conflict_description = conflict_payload.get("description", "")
                        except (ValueError, TypeError):
                            conflict_description = ""
                        conflict_kind = _classify_telegram_conflict(conflict_description)
                        self.last_error = f"Telegram getUpdates conflict: {conflict_kind}"
                        log.warning("Telegram getUpdates returned HTTP 409 (%s); backing off without exposing credentials", conflict_kind)
                        self.stop_event.wait(min(30.0, max(5.0, delay)))
                        delay = min(30.0, delay * 2)
                        continue
                    response.raise_for_status()
                    payload = response.json()
                    if not payload.get("ok"):
                        raise RuntimeError("Telegram getUpdates returned ok=false")
                    self.auth_failed = False
                    self.last_error = ""
                    self.last_success_at = datetime.now(IST).isoformat(timespec="seconds")
                    for update in payload.get("result", []):
                        update_id = int(update.get("update_id", 0))
                        self._handle_update(update)
                        self.offset = max(self.offset, update_id + 1)
                        set_persistent_state(self.store, "telegram_update_offset", self.offset)
                    delay = 1.0
                except Exception as exc:
                    self.last_error = f"{type(exc).__name__}: Telegram polling request failed"
                    log.warning("Telegram polling failed (%s); retrying with bounded backoff",
                                type(exc).__name__)
                    self.stop_event.wait(delay)
                    delay = min(30.0, delay * 2)
        finally:
            self._release_leader_lock()
            self.running = False

    def _answer_callback(self, callback_id, text):
        if not callback_id or not self.token:
            return
        try:
            requests.post(self._api("answerCallbackQuery"),
                json={"callback_query_id": callback_id, "text": text}, timeout=10)
        except requests.RequestException as exc:
            log.warning("Telegram callback acknowledgement failed (%s)", type(exc).__name__)

    def _handle_update(self, update):
        callback = update.get("callback_query")
        if callback:
            chat = (callback.get("message") or {}).get("chat") or {}
            if str(chat.get("id", "")) != self.chat_id:
                return
            try:
                prefix, raw_id, label = str(callback.get("data") or "").split(":", 2)
                if prefix != "fb" or label not in {"GOOD", "BAD", "LATE", "FAKE", "SKIP"}:
                    raise ValueError("invalid feedback")
                ok = self.store.set_feedback(int(raw_id), label)
                self._answer_callback(callback.get("id"), "Feedback saved" if ok else "Signal not found")
            except (ValueError, TypeError):
                self._answer_callback(callback.get("id"), "Invalid feedback")
            return

        message = update.get("message") or {}
        chat = message.get("chat") or {}
        if str(chat.get("id", "")) != self.chat_id:
            return
        text = str(message.get("text") or "").strip()
        if not text.startswith("/"):
            return
        parts = text.split()
        command = parts[0].split("@", 1)[0].lower()

        if command in ("/start", "/help"):
            self._reply(
                "<b>Normal NSE F&amp;O Signal Bot</b>\n"
                "/status · /signals · /stats\n"
                "/relabel <id> <GOOD|BAD|LATE|FAKE|SKIP>\n"
                "/train · /daytrain [status|report|on|off] · /proposals · /approve <id> · /rollback <id>\n"
                "/pnl [YYYY-MM-DD|week|month] · /mltrain · /mlstatus · /mlgate off|shadow|on\n"
                "/export · /shadow on|off · /pause · /resume\n"
                "/actualcost <signal_id> <quantity_units> <brokerage_rupees> <other_fees_rupees> <slippage_rupees>\n"
                "Signal-only: no order placement or execution.")
        elif command == "/status":
            status = self.engine.status()
            upstox = self.engine.client.diagnostics() if hasattr(self.engine.client, "diagnostics") else {}
            feed = getattr(self.engine, "market_stream", None)
            feed_ok = bool(feed and feed.diagnostics().get("connected"))
            self._reply(
                f"<b>Bot:</b> {'PAUSED' if getattr(self.engine, 'paused', False) else 'RUNNING'}\n"
                f"<b>Symbols:</b> {status.get('symbols', status.get('universe_size', 'n/a'))}\n"
                f"<b>Upstox auth failed:</b> {upstox.get('auth_failed', 'n/a')}\n"
                f"<b>Market feed:</b> {'connected' if feed_ok else 'not connected'}")
        elif command == "/signals":
            rows = self._recent()
            lines = ["<b>Recent signals</b>"] + [
                f"{r.get('symbol')} · {r.get('side')} · entry {r.get('entry')} · SL {r.get('sl')} · {r.get('status')}"
                for r in rows[:8]]
            self._reply("\n".join(lines) if rows else "No signal records are available.")
        elif command == "/stats":
            rows = self.store.stats(datetime.now(IST).date() - timedelta(days=30))
            if not rows:
                self._reply("No closed signal outcomes yet.")
            else:
                lines = ["<b>Last 30 days</b>"]
                for row in rows:
                    closed, wins = row.get("closed", 0), row.get("wins", 0)
                    wr = 100.0 * wins / closed if closed else 0.0
                    avg_r = row.get("sum_r", 0.0) / closed if closed else 0.0
                    mfe, mae = row.get("avg_mfe_r"), row.get("avg_mae_r")
                    excursion = f" · MFE {mfe:.2f}R / MAE {mae:.2f}R" if mfe is not None and mae is not None else ""
                    lines.append(f"{row.get('module')}: {closed} closed · {wr:.1f}% wins · {avg_r:.2f} avg R{excursion}")
                self._reply("\n".join(lines))
        elif command == "/relabel":
            if len(parts) != 3 or parts[2].upper() not in {"GOOD", "BAD", "LATE", "FAKE", "SKIP"}:
                self._reply("Usage: /relabel <signal_id> <GOOD|BAD|LATE|FAKE|SKIP>")
            else:
                try:
                    ok = self.store.set_feedback(int(parts[1]), parts[2].upper())
                except ValueError:
                    ok = False
                self._reply("Human label saved; it takes precedence over the automatic label." if ok else "Signal ID not found.")
        elif command == "/train":
            from .training import build_proposal
            rows = self.store.training_rows(datetime.now(IST).date() - timedelta(days=180))
            report = build_proposal(rows)
            proposal = report.get("proposal")
            if proposal:
                proposal["report"] = {k: report.get(k) for k in ("samples", "distinct_days", "folds", "overlap_purged", "boundary_purged", "train", "validation", "rolling_fold_scores", "fold_reports", "held_out_test", "baseline_test")}
                save_training_proposal(self.store, proposal)
                self._reply(f"<b>Proposal {proposal['id']} created.</b>\nUse /proposals to inspect. Nothing was applied.")
            else:
                self._reply(f"Trainer: {report.get('status')} · samples {report.get('samples', 0)} · overlap purged {report.get('overlap_purged', 0)} · required {report.get('required', 'n/a')}. No proposal.")
        elif command == "/pnl":
            from .config import PNL_CAPITAL, PNL_RISK_PCT, TRAINING_COST_R
            from .pnl import day_report, format_day_report, period_report
            arg = parts[1].lower() if len(parts) > 1 else "today"
            today = datetime.now(IST).date()
            if arg in ("week", "month"):
                days = 7 if arg == "week" else 30
                rows = self.store.training_rows(today - timedelta(days=days))
                rep = period_report(rows, TRAINING_COST_R, PNL_CAPITAL, PNL_RISK_PCT)
                if not rep.get("n"):
                    self._reply("No closed signals in that period.")
                else:
                    self._reply(
                        f"<b>PnL last {days} days</b> · {rep['n']} closed over {rep['days']} days\n"
                        f"Net R {rep['sum_r']:+.2f} · win rate {rep['win_rate_pct']}% "
                        f"(break-even {rep.get('breakeven_win_rate_pct', 'n/a')}%)\n"
                        f"Expectancy {rep['expectancy_r']:+.3f}R · PF {rep['profit_factor']} · "
                        f"max DD {rep['max_drawdown_r']:.2f}R\n"
                        f"Positive days {rep.get('positive_days_pct', 'n/a')}%"
                        + (f"\n≈ Rs {rep['pnl_rs']:+,.0f}" if 'pnl_rs' in rep else ""))
            else:
                try:
                    day = today if arg == "today" else datetime.strptime(arg, "%Y-%m-%d").date()
                except ValueError:
                    self._reply("Usage: /pnl [YYYY-MM-DD|today|week|month]")
                    return
                rows = self.store.training_rows(day - timedelta(days=1))
                self._reply(format_day_report(day_report(rows, day, TRAINING_COST_R, PNL_CAPITAL, PNL_RISK_PCT)))
        elif command == "/mltrain":
            from . import ml_model
            rows = self.store.training_rows(datetime.now(IST).date() - timedelta(days=365))
            result = ml_model.train(rows)
            if result["model"]:
                set_persistent_state(self.store, "ml_model", result["model"])
                set_persistent_state(self.store, "ml_report", result["report"])
                if hasattr(self.engine, "_ml_cache"):
                    self.engine._ml_cache = None
            self._reply(ml_model.format_report(result["status"], result["report"]))
        elif command == "/mlstatus":
            from . import ml_model
            from .config import ML_GATE_MODE
            model = get_persistent_state(self.store, "ml_model", None)
            mode = get_persistent_state(self.store, "ml_gate_mode", None) or ML_GATE_MODE
            if not ml_model.model_is_valid(model):
                self._reply(f"No trained model. Gate mode: {mode}. Run /mltrain.")
            else:
                top = sorted(model["coefficients"].items(), key=lambda kv: -abs(kv[1]))[:5]
                self._reply(
                    f"<b>ML model</b> trained {model['trained_at'][:16]} · {model['samples']} samples · "
                    f"{model['distinct_days']} days\nThreshold P(win) ≥ {model['threshold']} · gate mode: {mode}\n"
                    "Strongest drivers: " + ", ".join(f"{k} {v:+.2f}" for k, v in top))
        elif command == "/mlgate":
            if len(parts) != 2 or parts[1].lower() not in {"off", "shadow", "on"}:
                self._reply("Usage: /mlgate off|shadow|on")
            else:
                set_persistent_state(self.store, "ml_gate_mode", parts[1].lower())
                if hasattr(self.engine, "_ml_cache"):
                    self.engine._ml_cache = None
                self._reply({"off": "ML gate off.",
                             "shadow": "ML gate in shadow mode: P(win) is logged on each signal, nothing is blocked.",
                             "on": "ML gate ON: signals below the trained threshold are blocked. Needs a model that passed /mltrain."}[parts[1].lower()])
        elif command in ("/daytrain", "/entrytrain"):
            from .entry_training import current_report, enabled, format_daily_report, set_enabled
            action = parts[1].lower() if len(parts) > 1 else "status"
            if action == "on":
                set_enabled(self.store, True)
                self._reply("One-day entry timing lab enabled. It records shadow observations only; live signals are unchanged.")
            elif action == "off":
                set_enabled(self.store, False)
                self._reply("One-day entry timing lab disabled. Existing signal tracking and live strategy are unchanged.")
            elif action in {"status", "report"}:
                report = current_report(self.store)
                prefix = f"Collection enabled: {enabled(self.store)}\n"
                self._reply(prefix + format_daily_report(report))
            else:
                self._reply("Usage: /daytrain [status|report|on|off]")
        elif command == "/proposals":
            history = get_persistent_state(self.store, "training_proposals", [])
            proposal = get_persistent_state(self.store, "training_proposal", None)
            if not history and not proposal:
                self._reply("No proposal. Run /train after enough completed outcomes.")
            else:
                lines = ["<b>Training proposals (latest 10)</b>"]
                for item in history[-10:]:
                    lines.append(f"{item.get('id')} · {item.get('state', 'PENDING')} · {item.get('diff', {})}")
                if proposal:
                    lines.append("Latest validation and held-out report:")
                    report = proposal.get("report") or {}
                    for section in ("train", "validation", "held_out_test", "baseline_test"):
                        if report.get(section):
                            lines.append(f"{section}: {report[section]}")
                lines.append("Research-only. No proposal changes the live strategy.")
                self._reply("\n".join(lines))
        elif command == "/shadow":
            if len(parts) != 2 or parts[1].lower() not in {"on", "off"}:
                self._reply("Usage: /shadow on|off")
            else:
                enabled = parts[1].lower() == "on"
                set_persistent_state(self.store, "training_shadow_mode", enabled)
                self._reply("Shadow evaluation enabled; proposed filters are logged only and cannot block alerts." if enabled else "Shadow evaluation disabled.")
        elif command in ("/approve", "/rollback"):
            proposal = find_training_proposal(self.store, parts[1]) if len(parts) == 2 else None
            if not proposal:
                self._reply(f"Usage: {command} <known_proposal_id> · inspect /proposals first.")
            else:
                proposal["state"] = "APPROVED_STAGED" if command == "/approve" else "ROLLED_BACK"
                save_training_proposal(self.store, proposal)
                self._reply("Approved proposal staged for manual review; live strategy unchanged." if command == "/approve" else "Proposal rolled back; live strategy unchanged.")
        elif command == "/export":
            rows = self.store.training_rows(datetime.now(IST).date() - timedelta(days=30))
            csv_content = build_training_export_csv(rows)
            try:
                response = requests.post(
                    self._api("sendDocument"),
                    data={"chat_id": self.chat_id, "caption": "Last 30 days of signal outcomes"},
                    files={"document": ("signal_outcomes.csv", csv_content.encode("utf-8"), "text/csv")},
                    timeout=30,
                )
                response.raise_for_status()
                payload = response.json()
                if not payload.get("ok"):
                    raise RuntimeError("Telegram sendDocument returned ok=false")
            except Exception:
                log.exception("Telegram CSV export failed")
                self._reply("CSV export failed. Check Telegram connectivity and bot permissions.")
        elif command == "/actualcost":
            if len(parts) != 6:
                self._reply("Usage: /actualcost <signal_id> <quantity_units> <brokerage_rupees> <other_fees_rupees> <slippage_rupees> — enter values from your broker record.")
            else:
                try:
                    signal_id = int(parts[1])
                    quantity = int(parts[2])
                    brokerage = float(parts[3])
                    other_fees = float(parts[4])
                    slippage = float(parts[5])
                    if quantity <= 0 or min(brokerage, other_fees, slippage) < 0:
                        raise ValueError("costs must be non-negative; quantity must be positive")
                    ok = self.store.update_actual_option_costs(
                        signal_id, quantity, brokerage, other_fees, slippage,
                        datetime.now(IST).isoformat()
                    )
                except (ValueError, TypeError):
                    ok = False
                self._reply(
                    "Actual brokerage, other fees and slippage saved separately from your broker reconciliation."
                    if ok else "Could not save costs. Check the option signal ID, quantity and non-negative rupee amounts."
                )
        elif command == "/pause":
            self.engine.paused = True
            set_persistent_state(self.store, "paused", True)
            self._reply("⏸ Scanning paused. Existing signal tracking remains active.")
        elif command == "/resume":
            self.engine.paused = False
            set_persistent_state(self.store, "paused", False)
            self._reply("▶️ Scanning resumed.")
        else:
            self._reply("Unknown command. Send /help.")

    def _recent(self):
        if getattr(self.store, "kind", "") == "postgres":
            rows = self.store._run("SELECT symbol, side, entry, sl, status FROM signals ORDER BY id DESC LIMIT 8", fetch="all")
            return [{"symbol": r[0], "side": r[1], "entry": r[2], "sl": r[3], "status": r[4]} for r in rows]
        rows = sorted(getattr(self.store, "rows", []), key=lambda row: row.get("id", 0), reverse=True)
        return rows[:8]

    def _reply(self, text):
        try:
            send(text)
        except Exception:
            log.exception("Telegram command reply failed")
