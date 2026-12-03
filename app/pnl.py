"""One-day (and multi-day) PnL formulas for the signal bot.

All results are measured in R (multiples of the initial stop distance of the
underlying) and, optionally, converted to rupees with a fixed-fractional risk
model. These are *underlying-price* results, not option-premium P&L.

Formulas
--------
Per trade (net R):
    net_R_i = gross_R_i - cost_R
    gross_R_i comes from app.tracker.simulate (SL = -1R, TP1_BE = +0.5*R1,
    TP2 = 0.5*R1 + 0.5*R2, EOD = mark-to-market). cost_R is the configured
    round-trip cost expressed in R (TRAINING_COST_R).

One-day PnL:
    day_R      = sum_i net_R_i
    risk_amt   = capital * risk_pct            (rupees risked per signal, 1R)
    day_PnL_Rs = day_R * risk_amt

Quality of the day / the sample:
    win_rate    = wins / n
    payoff      = avg_win_R / |avg_loss_R|
    expectancy  = win_rate*avg_win_R - (1-win_rate)*|avg_loss_R|   (= mean net R)
    profit_factor = gross_profit / gross_loss
    max_drawdown_R = largest peak-to-trough fall of the cumulative-R curve
                     (trades ordered by entry time)
    break-even win rate for a given payoff = 1 / (1 + payoff)

Only closed outcomes count; OPEN / TP1 (still running) rows are excluded so a
day is never scored on unfinished trades.
"""
from __future__ import annotations

from datetime import date, datetime
from math import isfinite, sqrt
from statistics import mean, pstdev
from typing import Iterable, Optional

CLOSED_EXCLUDED = {"OPEN", "TP1", "EXPIRED"}


def _num(value) -> Optional[float]:
    try:
        x = float(value)
    except (TypeError, ValueError):
        return None
    return x if isfinite(x) else None


def net_r(gross_r, cost_r: float = 0.0) -> Optional[float]:
    """Net R of one trade: gross R minus the round-trip cost in R."""
    g = _num(gross_r)
    return None if g is None else g - max(0.0, float(cost_r or 0.0))


def breakeven_win_rate(avg_win_r: float, avg_loss_r: float) -> Optional[float]:
    """Win rate (0-1) needed for zero expectancy given the observed payoff."""
    w, l = _num(avg_win_r), _num(avg_loss_r)
    if w is None or l is None or w <= 0 or l == 0:
        return None
    return 1.0 / (1.0 + w / abs(l))


def summarize(net_rs: Iterable[float], capital: float = 0.0, risk_pct: float = 0.0) -> dict:
    """Aggregate a time-ordered sequence of net-R results.

    capital/risk_pct (e.g. 100000, 0.01 -> Rs 1,000 per 1R) add rupee fields.
    """
    values = [v for v in (_num(x) for x in net_rs) if v is not None]
    out = {"n": len(values)}
    if not values:
        return out
    wins = [v for v in values if v > 0]
    losses = [v for v in values if v < 0]
    equity = peak = max_dd = 0.0
    for v in values:
        equity += v
        peak = max(peak, equity)
        max_dd = max(max_dd, peak - equity)
    gross_profit, gross_loss = sum(wins), abs(sum(losses))
    avg_win = mean(wins) if wins else 0.0
    avg_loss = mean(losses) if losses else 0.0
    win_rate = len(wins) / len(values)
    out.update({
        "wins": len(wins), "losses": len(losses),
        "win_rate_pct": round(100 * win_rate, 1),
        "sum_r": round(sum(values), 4),
        "expectancy_r": round(mean(values), 4),
        "avg_win_r": round(avg_win, 4), "avg_loss_r": round(avg_loss, 4),
        "payoff": round(avg_win / abs(avg_loss), 3) if avg_loss else None,
        "profit_factor": round(gross_profit / gross_loss, 3) if gross_loss else None,
        "max_drawdown_r": round(max_dd, 4),
        "best_r": round(max(values), 4), "worst_r": round(min(values), 4),
    })
    be = breakeven_win_rate(avg_win, avg_loss)
    if be is not None:
        out["breakeven_win_rate_pct"] = round(100 * be, 1)
    risk_amt = float(capital or 0.0) * float(risk_pct or 0.0)
    if risk_amt > 0:
        out["risk_per_trade_rs"] = round(risk_amt, 2)
        out["pnl_rs"] = round(sum(values) * risk_amt, 2)
        out["max_drawdown_rs"] = round(max_dd * risk_amt, 2)
    return out


def sharpe_like(day_rs: Iterable[float]) -> Optional[float]:
    """Mean/stdev of daily R (not annualised); needs >= 3 days."""
    values = [v for v in (_num(x) for x in day_rs) if v is not None]
    if len(values) < 3:
        return None
    sd = pstdev(values)
    return round(mean(values) / sd, 3) if sd > 0 else None


def _day_of(row) -> Optional[date]:
    ts = row.get("bar_ts")
    if isinstance(ts, datetime):
        return ts.date()
    if isinstance(ts, date):
        return ts
    try:
        return datetime.fromisoformat(str(ts)).date()
    except (TypeError, ValueError):
        return None


def closed_net_rs(rows: Iterable[dict], cost_r: float = 0.0, day: Optional[date] = None):
    """Time-ordered net R of closed rows (optionally one day).

    Uses stored net_r when present, otherwise gross r_result/gross_r minus cost.
    SKIP-labelled rows are not excluded: PnL is about what was signalled.
    """
    selected = []
    for row in rows:
        if str(row.get("status") or "").upper() in CLOSED_EXCLUDED:
            continue
        if day is not None and _day_of(row) != day:
            continue
        value = _num(row.get("net_r"))
        if value is None:
            value = net_r(row.get("gross_r", row.get("r_result")), cost_r)
        if value is None:
            continue
        selected.append((row.get("bar_ts"), row.get("id", 0), value))
    selected.sort(key=lambda item: (str(item[0]), item[1]))
    return [item[2] for item in selected]


def day_report(rows: Iterable[dict], day: date, cost_r: float = 0.0,
               capital: float = 0.0, risk_pct: float = 0.0) -> dict:
    rows = list(rows)
    report = summarize(closed_net_rs(rows, cost_r, day), capital, risk_pct)
    report["day"] = day.isoformat()
    report["open_or_unfinished"] = sum(
        1 for r in rows
        if _day_of(r) == day and str(r.get("status") or "").upper() in CLOSED_EXCLUDED)
    for side in ("LONG", "SHORT"):
        side_rows = [r for r in rows if str(r.get("side") or "").upper() == side]
        part = summarize(closed_net_rs(side_rows, cost_r, day))
        if part.get("n"):
            report["call" if side == "LONG" else "put"] = {
                k: part[k] for k in ("n", "win_rate_pct", "sum_r") if k in part}
    return report


def period_report(rows: Iterable[dict], cost_r: float = 0.0,
                  capital: float = 0.0, risk_pct: float = 0.0) -> dict:
    """Multi-day summary plus per-day R, positive-day ratio and Sharpe-like."""
    rows = list(rows)
    days = sorted({d for d in (_day_of(r) for r in rows) if d})
    per_day = {d: sum(closed_net_rs(rows, cost_r, d)) for d in days
               if closed_net_rs(rows, cost_r, d)}
    report = summarize(closed_net_rs(rows, cost_r), capital, risk_pct)
    report["days"] = len(per_day)
    if per_day:
        report["positive_days_pct"] = round(
            100 * sum(v > 0 for v in per_day.values()) / len(per_day), 1)
        report["sharpe_like_daily"] = sharpe_like(per_day.values())
    return report


def format_day_report(report: dict) -> str:
    if not report.get("n"):
        return f"{report.get('day', 'Day')}: no closed signals yet."
    lines = [
        f"<b>PnL {report['day']}</b> · {report['n']} closed",
        f"Net R {report['sum_r']:+.2f} · win rate {report['win_rate_pct']}% "
        f"(break-even {report.get('breakeven_win_rate_pct', 'n/a')}%)",
        f"Expectancy {report['expectancy_r']:+.3f}R · avg win {report['avg_win_r']:+.2f}R · "
        f"avg loss {report['avg_loss_r']:+.2f}R · PF {report['profit_factor']}",
        f"Max drawdown {report['max_drawdown_r']:.2f}R",
    ]
    if "pnl_rs" in report:
        lines.append(f"≈ Rs {report['pnl_rs']:+,.0f} at Rs {report['risk_per_trade_rs']:,.0f} risk per 1R")
    for key, label in (("call", "CALL"), ("put", "PUT")):
        if key in report:
            part = report[key]
            lines.append(f"{label}: {part['n']} · {part['win_rate_pct']}% · {part['sum_r']:+.2f}R")
    if report.get("open_or_unfinished"):
        lines.append(f"{report['open_or_unfinished']} still unfinished (not counted)")
    lines.append("Underlying-price R, not option-premium P&amp;L.")
    return "\n".join(lines)
