"""Build a validated historical-research instrument CSV from the live universe.

The default mode requires the complete live 150-symbol universe, including
point-in-time index futures. --stocks-only resolves the 144 approved stock
underlyings to their NSE_EQ cash keys and deliberately excludes indices. This
is the safe mode for multi-month historical candles until expiry-aware index
futures rollover is implemented.
"""
import argparse
import csv
import os
import sys
from datetime import datetime
from pathlib import Path

from app import symbols
from app.config import IST
from app.universe import build_universe, resolve_nse
from app.upstox import stream_master

FIELDS = [
    "symbol",
    "instrument_key",
    "price_source",
    "segment",
    "instrument_type",
    "expiry",
    "is_index",
]


def manifest_rows(universe, stocks_only: bool = False):
    """Validate and serialize the exact configured universe in stable order."""
    if not universe.ready:
        raise ValueError(
            "live universe is not ready: " + "; ".join(universe.validation_errors)
        )

    by_symbol = {}
    for item in universe.normal:
        if item.symbol in by_symbol:
            raise ValueError(f"duplicate resolved symbol: {item.symbol}")
        by_symbol[item.symbol] = item

    expected = list(symbols.FIXED_STOCK_SYMBOLS if stocks_only else symbols.FIXED_FNO_SYMBOLS)
    expected_count = len(expected)
    missing = sorted(set(expected) - set(by_symbol))
    unexpected = sorted(set(by_symbol) - set(expected))
    if len(by_symbol) != expected_count or missing or unexpected:
        raise ValueError(
            f"resolved universe mismatch: count={len(by_symbol)}, "
            f"expected={expected_count}, missing={missing}, unexpected={unexpected}"
        )

    rows = []
    seen_keys = set()
    for name in expected:
        item = by_symbol[name]
        key = (item.key or "").strip()
        is_index = bool(item.is_index)
        if stocks_only and is_index:
            raise ValueError(f"{name}: index unexpectedly present in stocks-only manifest")
        expected_segment = "NSE_FO" if is_index else "NSE_EQ"
        if not key or "|" not in key:
            raise ValueError(f"{name}: missing or malformed instrument_key")
        segment, _identifier = key.split("|", 1)
        if segment != expected_segment:
            raise ValueError(
                f"{name}: expected {expected_segment}, got {segment}"
            )
        if key in seen_keys:
            raise ValueError(f"duplicate instrument_key: {key}")
        seen_keys.add(key)
        rows.append({
            "symbol": name,
            "instrument_key": key,
            "price_source": "index_future" if is_index else "cash_equity",
            "segment": segment,
            "instrument_type": "FUT" if is_index else "EQ",
            "expiry": item.expiry if is_index else "",
            "is_index": "true" if is_index else "false",
        })
    return rows


def write_manifest(rows, destination: Path):
    """Atomically write a downloader-compatible CSV."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    temp = destination.with_suffix(destination.suffix + ".tmp")
    try:
        with temp.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=FIELDS)
            writer.writeheader()
            writer.writerows(rows)
        os.replace(temp, destination)
    finally:
        if temp.exists():
            temp.unlink()


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output", type=Path, default=Path("research_instruments.csv"),
        help="output CSV path (default: research_instruments.csv)",
    )
    parser.add_argument(
        "--stocks-only", action="store_true",
        help="resolve only the 144 approved stock cash-equity instruments; exclude index futures",
    )
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    try:
        if args.stocks_only:
            master_rows = stream_master("NSE")
            stock_names = set(symbols.FIXED_STOCK_SYMBOLS)
            # resolve_nse includes all index futures when no explicit index
            # allowlist is supplied. Filter those rows before resolution so
            # this mode cannot accidentally pull a current index future.
            stock_rows = [
                row for row in master_rows
                if (
                    row.get("segment") == "NSE_EQ"
                    and row.get("trading_symbol") in stock_names
                ) or (
                    row.get("segment") == "NSE_FO"
                    and row.get("underlying_symbol") in stock_names
                )
            ]
            universe = resolve_nse(
                stock_rows, datetime.now(IST), symbols.FIXED_STOCK_SYMBOLS, [],
                require_options=True,
            )
        else:
            universe = build_universe()
        rows = manifest_rows(universe, stocks_only=args.stocks_only)
        write_manifest(rows, args.output)
    except Exception as exc:
        print(f"Instrument manifest not written: {exc}", file=sys.stderr)
        return 1
    print(f"Wrote {len(rows)} validated instruments to {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
