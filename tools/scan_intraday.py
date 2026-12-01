"""One-shot intraday national-team scan: pull, score, emit, discard.

Why this is a tool and not a stored source
------------------------------------------
Storing every minute bar for every ETF is the wrong shape for this question.
A national-team trace is a *derived signal*, not raw truth: it is computed once
per session from a bounded daily window, then the raw bars can be thrown away.
Baostock serves historical 5-minute bars on demand, so a scan can be re-run for
any date without a local minute-bar archive. This is the "raw events vs derived
analytics" trade-off (Kappa with a zero-length log): we keep the signal, not the
stream.

Memory is O(one ETF x one day) because each ETF is scored before the next is
fetched. Nothing is written to the catalog, so the 21 GB single-writer database
is never opened. That is the whole point: scan once, emit a verdict, discard.

Usage
-----
    .venv/bin/python tools/scan_intraday.py 2026-11-27
    .venv/bin/python tools/scan_intraday.py            # most recent weekday
    .venv/bin/python tools/scan_intraday.py 2026-11-27 --json
"""
from __future__ import annotations

import argparse
import json
import signal
import sys
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "tools"))

from collect.methods import BaostockDaily  # noqa: E402
from collect.intraday import analyse  # noqa: E402

# The same broad-based basket the daily radar watches (registry national_team).
# Kept as a local default so the probe stays independent of the catalog.
WATCHLIST = [
    "sh.510300", "sh.510310", "sz.159919", "sh.510330", "sh.510050",
    "sh.510500", "sh.512500", "sh.512100", "sz.159845", "sh.588000",
    "sh.588080", "sz.159915",
]
MIN_BREADTH = 5        # how many funds must burst together to call a trace
RESIDUAL_THRESHOLD = 0.10  # 10% of daily amount in one 15-min residual window
BAR_FIELDS = ["date", "time", "code", "close", "volume", "amount"]


def _recent_weekday() -> str:
    day = date.today()
    while day.weekday() >= 5:
        day -= timedelta(days=1)
    return day.isoformat()


def scan(day: str, *, codes: list[str] | None = None,
         threshold: float = RESIDUAL_THRESHOLD,
         min_breadth: int = MIN_BREADTH,
         interval: float = 0.3) -> dict:
    """Score one session; return only the verdict. Raw bars are never retained."""
    if threshold <= 0 or min_breadth < 1:
        raise ValueError("threshold must be positive and min_breadth >= 1")
    basket = codes or WATCHLIST
    handler = BaostockDaily({"params": {"interval": interval, "retries": 1}})
    # One login, one batch query, one logout. BaostockDaily.collect loops codes
    # internally — calling it once per fund would pay 24 handshakes for 12 funds.
    request = {"codes": list(basket), "start": day, "end": day,
               "frequency": "5", "adjustflag": "3", "fields": BAR_FIELDS}
    try:
        packet = handler.collect(request)
    except Exception as error:
        return {"date": day, "signal": False, "burst_count": 0,
                "scored_count": 0, "min_breadth": min_breadth,
                "threshold": threshold, "hits": [],
                "errors": [{"code": "*", "error": str(error)[:160]}]}
    by_code: dict[str, list] = {}
    for row in packet["records"]:
        if row.get("amount") is not None:
            by_code.setdefault(row["code"], []).append(row)

    hits, scored, errors = [], 0, []
    for code in basket:
        rows = by_code.get(code, [])
        if len(rows) < 40:  # an incomplete session cannot be scored
            errors.append({"code": code, "error": f"only {len(rows)} bars"})
            continue
        result = analyse([float(r["amount"]) for r in rows], threshold=threshold)
        scored += 1
        if result["burst"]:
            hits.append({
                "code": code,
                "residual_share": result["residual_window_share"],
                "window_start_bucket": result["residual_window_start"],
                "window_time": rows[result["residual_window_start"]]["time"],
                "raw_share": result["raw_window_share"],
            })
    hits.sort(key=lambda h: h["residual_share"], reverse=True)
    return {
        "date": day,
        "signal": len(hits) >= min_breadth,
        "burst_count": len(hits),
        "scored_count": scored,
        "min_breadth": min_breadth,
        "threshold": threshold,
        "hits": hits,
        "errors": errors,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("date", nargs="?", default=_recent_weekday(),
                        help="session date YYYY-MM-DD (default: recent weekday)")
    parser.add_argument("--threshold", type=float, default=RESIDUAL_THRESHOLD)
    parser.add_argument("--min-breadth", type=int, default=MIN_BREADTH)
    parser.add_argument("--json", action="store_true", help="emit raw JSON")
    args = parser.parse_args()

    report = scan(args.date, threshold=args.threshold,
                  min_breadth=args.min_breadth)
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return
    verdict = "NATIONAL TEAM TRACE" if report["signal"] else "no trace"
    print(f"{report['date']}  {verdict}  "
          f"({report['burst_count']}/{report['scored_count']} funds burst, "
          f"need {report['min_breadth']})")
    for hit in report["hits"]:
        print(f"  {hit['code']}  +{hit['residual_share']:.1%} "
              f"@ {hit['window_time']}")
    if report["errors"]:
        print(f"  skipped {len(report['errors'])} fund(s)")


if __name__ == "__main__":
    main()
