# Historical 5-minute research dataset

This collector is a local, research-only utility. It does not start FastAPI/the scanner, send Telegram messages, write Neon rows, place orders, or alter live strategy configuration.

## Scope

- 144 approved stock underlyings from `app/symbols.py`, resolved to their `NSE_EQ` cash instrument keys from the Upstox NSE instrument master.
- Completed 5-minute OHLCV candles from Upstox Historical Candle V3.
- Six configured index underlyings are deliberately excluded. Their historical futures access must be verified separately; do not silently substitute cash/index keys or infer index coverage from the stock dataset.
- Inclusive date range, split into non-overlapping 28-calendar-day requests (inside the V3 one-month window).
- Per-symbol CSV files plus an atomic `manifest.json`. Successful chunks are skipped on rerun; failed chunks remain retryable.

## Run locally

Use Python 3.11 in the repository environment. Set the read-only Upstox Analytics Token in your local shell; never commit it or paste it into chat.

```bash
export UPSTOX_ANALYTICS_TOKEN='your-local-token'
python -m app.historical_dataset \
  --from-date YYYY-MM-DD \
  --to-date YYYY-MM-DD \
  --output research_data/nse_5m
```

Choose a date range spanning 26 actual NSE trading sessions (six warm-up sessions followed by twenty evaluation sessions), using the exchange calendar to account for holidays. The downloader intentionally does not guess the exchange holiday calendar. It stores the full requested range; downstream research must split by complete trading dates chronologically and keep the first six sessions for indicator warm-up.

## Files and validation

- `SYMBOL.csv`: timestamp (IST), open, high, low, close, volume.
- `manifest.json`: source, timeframe, requested dates, per-symbol instrument key, completed/failed request chunks, row counts, observed-session counts and quality details.
- A full observed session is checked against 75 timestamps from 09:15 through 15:25 IST.
- Missing five-minute bars inside an observed session are reported. Duplicate timestamps are removed before output.
- Weekends and exchange holidays are not called missing sessions. `calendar_gap_detection=false` is explicit because the collector has no exchange-calendar dependency; compare the manifest against the official NSE calendar before declaring 26-session coverage.
- `status=complete` means all API chunks for that symbol returned successfully, not that all expected market sessions were present. Review each symbol's `quality` and the actual date coverage before analysis.
- The tool exits with code 2 when any stock key is missing or any API chunk is incomplete. Fix credentials/access or retry the same command; successful chunks are resumed.

## Research safeguards

Do not use incomplete sessions, duplicate bars, future candles, or the signal candle's post-entry high/low as outcome data. Keep train/validation/held-out partitions chronological and separated by complete trading dates. The 35% positive-trade / 60% positive-session / positive-net-R criteria remain acceptance gates, not performance claims or guarantees. Historical underlying-price R is not actual option-premium P&L.

## Tests

```bash
pytest -q tests/test_historical_dataset.py
```
