from datetime import date, datetime, timedelta, timezone

from app import pnl

IST = timezone(timedelta(hours=5, minutes=30))


def _row(i, r, status="SL", side="LONG", day=1):
    return {"id": i, "bar_ts": datetime(2026, 11, day, 9, 20, tzinfo=IST) + timedelta(minutes=5 * i),
            "status": status, "side": side, "net_r": r}


def test_summarize_formulas():
    s = pnl.summarize([0.75, -1.0, 0.75, -1.0, 1.5], capital=100000, risk_pct=0.01)
    assert s["n"] == 5 and s["wins"] == 3
    assert s["win_rate_pct"] == 60.0
    assert s["sum_r"] == 1.0
    assert s["expectancy_r"] == 0.2
    assert s["profit_factor"] == 1.5
    assert s["max_drawdown_r"] == 1.25   # peak 0.75 -> trough -0.5
    assert s["pnl_rs"] == 1000.0 and s["risk_per_trade_rs"] == 1000.0
    # expectancy = win_rate*avg_win - (1-win_rate)*|avg_loss|
    assert abs(0.6 * s["avg_win_r"] - 0.4 * abs(s["avg_loss_r"]) - s["expectancy_r"]) < 1e-3


def test_breakeven_win_rate():
    assert abs(pnl.breakeven_win_rate(1.5, -1.0) - 0.4) < 1e-9
    assert pnl.breakeven_win_rate(0, -1) is None


def test_day_report_excludes_unfinished_and_other_days():
    rows = [_row(1, 0.75, "TP1_BE"), _row(2, -1.0, "SL", "SHORT"), _row(3, 0.5, "TP1"),
            _row(4, 2.0, "TP2", day=2)]
    rep = pnl.day_report(rows, date(2026, 11, 1))
    assert rep["n"] == 2 and rep["sum_r"] == -0.25
    assert rep["open_or_unfinished"] == 1
    assert rep["call"]["n"] == 1 and rep["put"]["n"] == 1


def test_cost_applied_only_when_net_missing():
    rows = [{"id": 1, "bar_ts": "2026-11-03T09:20:00+05:30", "status": "TP2", "gross_r": 1.0, "side": "LONG"}]
    assert pnl.closed_net_rs(rows, cost_r=0.1) == [0.9]


def test_period_report_days_and_positive_ratio():
    rows = [_row(1, 1.0, "TP2", day=1), _row(2, -1.0, "SL", day=2), _row(3, 0.8, "TP1_BE", day=3)]
    rep = pnl.period_report(rows)
    assert rep["days"] == 3 and rep["positive_days_pct"] == 66.7
