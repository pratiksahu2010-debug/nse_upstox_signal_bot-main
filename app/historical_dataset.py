"""Research-only downloader for a reproducible NSE F&O stock 5m dataset.

Run locally with UPSTOX_ANALYTICS_TOKEN set:
    python -m app.historical_dataset --from-date 2026-10-01 --to-date 2026-11-30

It never starts the scanner, writes to Neon, or changes live signal settings.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import tempfile
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo
from pathlib import Path
from typing import Iterable

import pandas as pd

from .symbols import FIXED_STOCK_SYMBOLS
from .upstox import UpstoxClient, stream_master

log = logging.getLogger("historical_dataset")
BAR_MINUTES = 5
SESSION_START = "09:15"
SESSION_LAST = "15:25"
EXPECTED_FULL_SESSION_BARS = 75
MAX_CHUNK_DAYS = 28  # safely inside Upstox V3's one-month intraday-history window
DATASET_VERSION = 1
OHLCV = ("open", "high", "low", "close", "volume")


def date_chunks(start: date, end: date, max_days: int = MAX_CHUNK_DAYS):
    """Yield inclusive, non-overlapping date windows no longer than max_days."""
    if start > end:
        raise ValueError("from-date must be on or before to-date")
    if not 1 <= int(max_days) <= MAX_CHUNK_DAYS:
        raise ValueError(f"max_days must be between 1 and {MAX_CHUNK_DAYS}")
    cursor = start
    while cursor <= end:
        chunk_end = min(end, cursor + timedelta(days=max_days - 1))
        yield cursor, chunk_end
        cursor = chunk_end + timedelta(days=1)


def stock_instrument_keys(rows: Iterable[dict]) -> dict[str, str]:
    """Resolve only the approved 144 NSE cash-equity instrument keys."""
    wanted = set(FIXED_STOCK_SYMBOLS)
    found: dict[str, str] = {}
    for row in rows:
        if not isinstance(row, dict) or row.get("segment") != "NSE_EQ":
            continue
        if row.get("instrument_type") != "EQ":
            continue
        symbol = row.get("trading_symbol")
        key = row.get("instrument_key")
        if symbol in wanted and key:
            found[str(symbol)] = str(key)
    return found


def _normalise_frame(frame: pd.DataFrame) -> pd.DataFrame:
    """Keep valid 5m OHLCV bars with IST timestamps and deterministic ordering."""
    columns = ["timestamp", *OHLCV]
    if frame is None or frame.empty:
        return pd.DataFrame(columns=columns)
    data = frame.copy()
    if "timestamp" in data.columns:
        stamps = pd.to_datetime(data.pop("timestamp"), errors="coerce", utc=True)
        stamps = stamps.dt.tz_convert("Asia/Kolkata")
    else:
        stamps = pd.to_datetime(data.index, errors="coerce", utc=True).tz_convert("Asia/Kolkata")
    data.index = stamps
    for col in OHLCV:
        if col not in data:
            data[col] = pd.NA
        data[col] = pd.to_numeric(data[col], errors="coerce")
    data = data[~data.index.isna()]
    values = data[list(OHLCV)].to_numpy(dtype=float)
    valid = pd.notna(data[list(OHLCV)]).all(axis=1).to_numpy(dtype=bool, copy=True)
    import numpy as np
    valid &= np.isfinite(values).all(axis=1)
    valid &= (data["volume"].to_numpy(dtype=float) >= 0)
    valid &= (data["high"].to_numpy(dtype=float) >= data[["open", "close", "low"]].max(axis=1).to_numpy(dtype=float))
    valid &= (data["low"].to_numpy(dtype=float) <= data[["open", "close", "high"]].min(axis=1).to_numpy(dtype=float))
    data = data.loc[valid, list(OHLCV)].sort_index()
    data = data[~data.index.duplicated(keep="last")]
    data = data.between_time(SESSION_START, SESSION_LAST, inclusive="both")
    data = data[(data.index.minute % BAR_MINUTES == 0)
                & (data.index.second == 0) & (data.index.microsecond == 0)]
    data.index.name = "timestamp"
    return data.reset_index()[columns]


def quality_summary(frame: pd.DataFrame) -> dict:
    """Report observed-session completeness without assuming weekends/holidays traded."""
    if frame is None or frame.empty:
        return {
            "bars": 0, "observed_sessions": 0, "complete_sessions": 0,
            "partial_sessions": {}, "duplicate_timestamps": 0,
            "intra_session_gaps": [], "calendar_gap_detection": False,
        }
    raw_stamps = (
        pd.to_datetime(frame["timestamp"], errors="coerce", utc=True)
        if "timestamp" in frame.columns
        else pd.to_datetime(frame.index, errors="coerce", utc=True)
    )
    duplicate_count = int(raw_stamps.duplicated().sum())
    data = _normalise_frame(frame)
    if data.empty:
        return {
            "bars": 0, "observed_sessions": 0, "complete_sessions": 0,
            "partial_sessions": {}, "duplicate_timestamps": duplicate_count,
            "intra_session_gaps": [], "calendar_gap_detection": False,
        }
    stamps = pd.to_datetime(data["timestamp"], utc=True).dt.tz_convert("Asia/Kolkata")
    day_groups = {}
    for day, group in data.assign(_day=stamps.dt.date).groupby("_day"):
        times = pd.DatetimeIndex(pd.to_datetime(group["timestamp"], utc=True).dt.tz_convert("Asia/Kolkata"))
        expected = pd.date_range(
            f"{day} {SESSION_START}", f"{day} {SESSION_LAST}",
            freq=f"{BAR_MINUTES}min", tz="Asia/Kolkata",
        )
        actual = times.sort_values().unique()
        missing = expected.difference(actual)
        day_groups[str(day)] = {
            "bars": int(len(actual)),
            "complete": bool(len(actual) == EXPECTED_FULL_SESSION_BARS and len(missing) == 0),
            "missing_bars": [x.strftime("%H:%M") for x in missing],
        }
    partial = {day: info for day, info in day_groups.items() if not info["complete"]}
    return {
        "bars": int(len(data)),
        "observed_sessions": len(day_groups),
        "complete_sessions": sum(1 for x in day_groups.values() if x["complete"]),
        "partial_sessions": partial,
        "duplicate_timestamps": duplicate_count,
        "intra_session_gaps": [
            {"date": day, "missing_times": info["missing_bars"]}
            for day, info in partial.items() if info["missing_bars"]
        ],
        "calendar_gap_detection": False,
    }


def _atomic_json(path: Path, payload: dict):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(prefix=path.name, suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, sort_keys=True)
            handle.write("\n")
        os.replace(temp_name, path)
    finally:
        if os.path.exists(temp_name):
            os.unlink(temp_name)


def _read_manifest(path: Path, start: date, end: date) -> dict:
    if path.exists():
        try:
            manifest = json.loads(path.read_text(encoding="utf-8"))
            if (manifest.get("dataset_version") == DATASET_VERSION
                    and manifest.get("from_date") == start.isoformat()
                    and manifest.get("to_date") == end.isoformat()):
                return manifest
        except (OSError, ValueError, TypeError):
            log.warning("Existing manifest is unreadable; starting a new manifest")
    return {
        "dataset_version": DATASET_VERSION,
        "timeframe": "5m",
        "timezone": "Asia/Kolkata",
        "from_date": start.isoformat(),
        "to_date": end.isoformat(),
        "universe": "FIXED_STOCK_SYMBOLS (144 NSE_EQ stocks)",
        "indices_included": False,
        "source": "Upstox V3 historical candles",
        "chunk_max_calendar_days": MAX_CHUNK_DAYS,
        "calendar_gap_detection": False,
        "symbols": {},
    }


def collect_dataset(client, keys: dict[str, str], start: date, end: date,
                    output_dir: str | Path) -> dict:
    """Download/resume each symbol and chunk; failed chunks remain retryable."""
    if start > end:
        raise ValueError("from-date must be on or before to-date")
    root = Path(output_dir)
    root.mkdir(parents=True, exist_ok=True)
    manifest_path = root / "manifest.json"
    manifest = _read_manifest(manifest_path, start, end)
    chunks = [(a, b) for a, b in date_chunks(start, end)]
    for symbol in FIXED_STOCK_SYMBOLS:
        key = keys.get(symbol)
        if not key:
            manifest["symbols"][symbol] = {"status": "instrument_key_missing", "instrument_key": None}
            _atomic_json(manifest_path, manifest)
            continue
        symbol_path = root / f"{symbol}.csv"
        prior = manifest["symbols"].get(symbol, {})
        completed = set(prior.get("completed_chunks", []))
        existing = pd.DataFrame(columns=["timestamp", *OHLCV])
        if symbol_path.exists():
            try:
                existing = pd.read_csv(symbol_path)
            except (OSError, pd.errors.ParserError, UnicodeDecodeError):
                log.warning("Could not read cached CSV for %s; re-fetching chunks", symbol)
                completed.clear()
                existing = pd.DataFrame(columns=["timestamp", *OHLCV])
        else:
            # A manifest without its data file is not a resumable completed cache.
            completed.clear()
        if not existing.empty:
            existing["timestamp"] = pd.to_datetime(existing["timestamp"], utc=True, errors="coerce")
            existing = existing.dropna(subset=["timestamp"])
            existing = existing[
                (existing["timestamp"] >= pd.Timestamp(start, tz="Asia/Kolkata").tz_convert("UTC"))
                & (existing["timestamp"] < (pd.Timestamp(end, tz="Asia/Kolkata") + pd.Timedelta(days=1)).tz_convert("UTC"))
            ]
        collected = [existing] if not existing.empty else []
        merged = existing.copy()
        errors = dict(prior.get("failed_chunks", {}))
        for chunk_start, chunk_end in chunks:
            chunk_id = f"{chunk_start.isoformat()}:{chunk_end.isoformat()}"
            if chunk_id in completed:
                continue
            try:
                batch = client.historical(key, chunk_start, chunk_end, interval=BAR_MINUTES)
                normal = _normalise_frame(batch)
                if not normal.empty:
                    collected.append(normal)
                completed.add(chunk_id)
                errors.pop(chunk_id, None)
            except Exception as exc:
                errors[chunk_id] = f"{type(exc).__name__}: {str(exc)[:240]}"
                log.error("Historical fetch failed symbol=%s range=%s: %s", symbol, chunk_id, exc)
            merged = pd.concat(collected, ignore_index=True) if collected else pd.DataFrame(columns=["timestamp", *OHLCV])
            if not merged.empty:
                merged["timestamp"] = pd.to_datetime(merged["timestamp"], utc=True, errors="coerce")
                merged = merged.dropna(subset=["timestamp"]).drop_duplicates("timestamp", keep="last")
                merged = merged.sort_values("timestamp")
                merged = merged[
                    (merged["timestamp"] >= pd.Timestamp(start, tz="Asia/Kolkata").tz_convert("UTC"))
                    & (merged["timestamp"] < (pd.Timestamp(end, tz="Asia/Kolkata") + pd.Timedelta(days=1)).tz_convert("UTC"))
                ]
                merged["timestamp"] = merged["timestamp"].dt.tz_convert("Asia/Kolkata").astype(str)
                temp_path = symbol_path.with_suffix(".csv.tmp")
                merged.to_csv(temp_path, index=False)
                os.replace(temp_path, symbol_path)
                collected = [merged]
            manifest["symbols"][symbol] = {
                "status": "complete" if len(completed) == len(chunks) and not errors else "partial",
                "instrument_key": key,
                "completed_chunks": sorted(completed),
                "failed_chunks": errors,
                "quality": quality_summary(merged if not merged.empty else pd.DataFrame()),
                "csv_file": symbol_path.name if symbol_path.exists() else None,
            }
            _atomic_json(manifest_path, manifest)
        # Ensure no data/no errors is still an explicit completed download.
        manifest["symbols"][symbol] = {
            "status": "complete" if len(completed) == len(chunks) and not errors else "partial",
            "instrument_key": key,
            "completed_chunks": sorted(completed),
            "failed_chunks": errors,
            "quality": quality_summary(merged),
            "csv_file": symbol_path.name if symbol_path.exists() else None,
        }
        _atomic_json(manifest_path, manifest)
    statuses = [item.get("status") for item in manifest["symbols"].values()]
    manifest["summary"] = {
        "configured_stocks": len(FIXED_STOCK_SYMBOLS),
        "symbols_with_keys": sum(1 for item in manifest["symbols"].values() if item.get("instrument_key")),
        "complete_symbols": statuses.count("complete"),
        "partial_symbols": statuses.count("partial"),
        "missing_instrument_symbols": statuses.count("instrument_key_missing"),
        "all_chunks_complete": statuses.count("complete") == len(FIXED_STOCK_SYMBOLS),
    }
    _atomic_json(manifest_path, manifest)
    return manifest


def main(argv=None):
    parser = argparse.ArgumentParser(description="Download a resumable NSE 5-minute OHLCV research dataset.")
    parser.add_argument("--from-date", required=True, type=date.fromisoformat, help="Inclusive YYYY-MM-DD")
    parser.add_argument("--to-date", required=True, type=date.fromisoformat, help="Inclusive YYYY-MM-DD")
    parser.add_argument("--output", default="research_data/nse_5m", help="Output directory (default: research_data/nse_5m)")
    args = parser.parse_args(argv)
    if args.from_date > args.to_date:
        parser.error("--from-date must be on or before --to-date")
    # Historical endpoints can include an unfinished current-session candle.
    # Requiring a prior local date keeps the exported research set completed-bar only.
    if args.to_date >= datetime.now(ZoneInfo("Asia/Kolkata")).date():
        parser.error("--to-date must be before today's date in Asia/Kolkata; collect only completed historical sessions")
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s")
    client = UpstoxClient()
    if not getattr(client, "_token", ""):
        parser.error("UPSTOX_ANALYTICS_TOKEN (or legacy UPSTOX_ACCESS_TOKEN) is required")
    log.info("Loading Upstox NSE instrument master")
    keys = stock_instrument_keys(stream_master("NSE"))
    log.info("Resolved %d/%d NSE cash-equity instrument keys", len(keys), len(FIXED_STOCK_SYMBOLS))
    manifest = collect_dataset(client, keys, args.from_date, args.to_date, args.output)
    log.info("Dataset collection summary: %s", manifest["summary"])
    return 0 if manifest["summary"]["all_chunks_complete"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
