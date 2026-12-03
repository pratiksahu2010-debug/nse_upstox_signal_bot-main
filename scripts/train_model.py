"""Train the entry-quality model from a training-set CSV and save it as JSON.

    python -m scripts.train_model --input research_results/training_set.csv \
        --output models/ml_model.json [--quality-gated-only]

The model file is picked up by the bot from ML_MODEL_PATH (default
models/ml_model.json) when no model has been trained live with /mltrain.
Nothing is written unless the model beats the unfiltered baseline on a
held-out final block of days. Past results do not guarantee future profit.
"""
import argparse
import json
import logging
import sys
from pathlib import Path

import pandas as pd

from app import ml_model
from app.pnl import summarize

log = logging.getLogger("train_model")
FEATURE_COLUMNS = ["ema9", "ema21", "ema21_slope", "vwap", "rsi", "rsi_prev", "adx", "adx_prev2",
                   "adx_max10", "pdi", "mdi", "atr", "atr_pct", "rvol", "crosses20", "body_frac",
                   "close_pos", "range_atr", "close"]


def rows_from_csv(path: Path, quality_gated_only: bool = False) -> list:
    frame = pd.read_csv(path)
    if quality_gated_only and "quality_reject" in frame:
        frame = frame[frame["quality_reject"].fillna("") == ""]
    rows = []
    for i, rec in enumerate(frame.to_dict("records")):
        snapshot = {k: rec[k] for k in FEATURE_COLUMNS if k in rec}
        snapshot["bar_ts"] = rec["bar_ts"]
        rows.append({"id": i + 1, "module": "normal", "bar_ts": rec["bar_ts"], "side": rec["side"],
                     "status": rec.get("status", "SL"), "net_r": rec["net_r"], "snapshot": snapshot})
    return rows


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input", required=True, type=Path)
    ap.add_argument("--output", type=Path, default=Path("models/ml_model.json"))
    ap.add_argument("--quality-gated-only", action="store_true",
                    help="train only on signals that pass the entry-quality gates (matches live flow)")
    args = ap.parse_args(argv)
    try:
        rows = rows_from_csv(args.input, args.quality_gated_only)
    except (OSError, ValueError, KeyError) as exc:
        log.error("could not read %s: %s", args.input, exc)
        return 1
    result = ml_model.train(rows)
    print(ml_model.format_report(result["status"], result["report"]).replace("<b>", "").replace("</b>", ""))
    print(json.dumps(summarize([r["net_r"] for r in rows]), indent=2))
    if not result["model"]:
        return 2
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result["model"], indent=2), encoding="utf-8")
    log.info("model saved to %s", args.output)
    return 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    sys.exit(main())
