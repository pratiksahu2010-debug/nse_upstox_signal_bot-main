from datetime import date
import json

import pandas as pd

from app.historical_dataset import (
    collect_dataset, date_chunks, quality_summary, stock_instrument_keys,
)
from app.symbols import FIXED_STOCK_SYMBOLS


def test_date_chunks_are_inclusive_non_overlapping_and_bounded():
    chunks = list(date_chunks(date(2026, 10, 1), date(2026, 11, 30)))
    assert chunks == [
        (date(2026, 10, 1), date(2026, 10, 28)),
        (date(2026, 10, 29), date(2026, 11, 25)),
        (date(2026, 11, 26), date(2026, 11, 30)),
    ]


def test_date_chunks_reject_invalid_ranges_and_oversized_windows():
    import pytest
    with pytest.raises(ValueError):
        list(date_chunks(date(2026, 11, 2), date(2026, 11, 1)))
    with pytest.raises(ValueError):
        list(date_chunks(date(2026, 11, 1), date(2026, 11, 2), max_days=31))


def test_stock_key_resolution_uses_only_fixed_nse_cash_equities():
    symbol = FIXED_STOCK_SYMBOLS[0]
    rows = [
        {"segment": "NSE_EQ", "instrument_type": "EQ", "trading_symbol": symbol,
         "instrument_key": "NSE_EQ|123"},
        {"segment": "NSE_FO", "instrument_type": "FUT", "trading_symbol": symbol,
         "instrument_key": "NSE_FO|456"},
        {"segment": "NSE_EQ", "instrument_type": "EQ", "trading_symbol": "NOT_IN_UNIVERSE",
         "instrument_key": "NSE_EQ|789"},
    ]
    assert stock_instrument_keys(rows) == {symbol: "NSE_EQ|123"}


def test_quality_summary_detects_missing_five_minute_bars():
    times = pd.date_range("2026-11-02 09:15", periods=75, freq="5min", tz="Asia/Kolkata")
    times = times.delete(4)
    frame = pd.DataFrame({
        "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5, "volume": 1000,
    }, index=times)
    report = quality_summary(frame)
    assert report["bars"] == 74
    assert report["observed_sessions"] == 1
    assert report["complete_sessions"] == 0
    assert report["intra_session_gaps"][0]["missing_times"] == ["09:35"]
    assert report["calendar_gap_detection"] is False


def test_collector_resumes_successful_chunks_and_records_manifest(tmp_path):
    symbol = FIXED_STOCK_SYMBOLS[0]

    class FakeClient:
        def __init__(self):
            self.calls = []

        def historical(self, key, from_date, to_date, interval):
            self.calls.append((key, from_date, to_date, interval))
            stamp = pd.Timestamp(from_date, tz="Asia/Kolkata") + pd.Timedelta(hours=9, minutes=15)
            return pd.DataFrame({
                "open": [100.0], "high": [101.0], "low": [99.0],
                "close": [100.5], "volume": [1000], "oi": [None],
            }, index=[stamp])

    client = FakeClient()
    start, end = date(2026, 10, 1), date(2026, 10, 29)
    keys = {symbol: "NSE_EQ|123"}
    first = collect_dataset(client, keys, start, end, tmp_path)
    assert len(client.calls) == 2
    assert first["symbols"][symbol]["status"] == "complete"
    assert first["symbols"][symbol]["quality"]["bars"] == 2
    assert first["summary"]["missing_instrument_symbols"] == len(FIXED_STOCK_SYMBOLS) - 1

    second = collect_dataset(client, keys, start, end, tmp_path)
    assert len(client.calls) == 2
    assert second["symbols"][symbol]["status"] == "complete"
    saved = pd.read_csv(tmp_path / f"{symbol}.csv")
    assert len(saved) == 2
    manifest = json.loads((tmp_path / "manifest.json").read_text())
    assert manifest["indices_included"] is False


def test_quality_summary_accepts_full_session_and_counts_duplicate_rows():
    times = pd.date_range("2026-11-03 09:15", periods=75, freq="5min", tz="Asia/Kolkata")
    frame = pd.DataFrame({
        "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5, "volume": 1000,
    }, index=times)
    frame = pd.concat([frame, frame.iloc[[0]]])
    report = quality_summary(frame)
    assert report["bars"] == 75
    assert report["complete_sessions"] == 1
    assert report["duplicate_timestamps"] == 1
