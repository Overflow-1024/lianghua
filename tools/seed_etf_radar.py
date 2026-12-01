"""Seed the standard ETF tables the national-team radar reads.

The UI radar is a reader: it never calls a provider itself. This tool is the
one-time (or occasional) writer that puts Sina's ETF directory and daily bars
into the registered lake tables, so every signal stays auditable and can be
reproduced from local data.

Usage:
    LIANGHUA_MEMORY_LIMIT=1GB .venv/bin/python tools/seed_etf_radar.py --limit 250
"""
from __future__ import annotations

import argparse
from datetime import date, timedelta
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / 'src'))

from collect import akshare_seed as ak  # noqa: E402
from market import build_data  # noqa: E402

CATALOGUE = 'source_d4e7be37972ff7fa29cc09e6'
BARS = 'source_af293ea1d4467d83424f773d'


def canonical(code: str) -> str:
    return f"{code[:2]}.{code[2:]}"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--limit', type=int, default=250,
                        help='how many of the most liquid ETFs to backfill')
    parser.add_argument('--days', type=int, default=70,
                        help='calendar days of daily bars to keep')
    parser.add_argument('--root', type=Path, default=ROOT,
                        help='project root (defaults to this repository)')
    args = parser.parse_args()
    if args.limit < 1 or args.days < 30:
        parser.error('limit must be positive and days must be at least 30')

    data = build_data(args.root.resolve())
    directory = ak.etf_directory()
    catalogue = []
    for row in directory:
        code = canonical(str(row['代码']))
        catalogue.append({
            'code': code, 'code_name': str(row['名称']).strip(), 'type': 'etf',
            'status': '1', 'ipoDate': None, 'outDate': None, 'raw_page': 0,
        })
    written = data.put_rows(CATALOGUE, catalogue, keys=('code',), on_conflict='skip')
    print(f'catalogue: {written.rows} rows written', flush=True)

    ranked = sorted(directory, key=lambda row: float(row['成交额'] or 0),
                    reverse=True)[:args.limit]
    since = (date.today() - timedelta(days=args.days)).isoformat()
    bars = []
    failed = []
    for index, row in enumerate(ranked, 1):
        symbol = str(row['代码'])
        try:
            history = ak.etf_history(symbol)
        except Exception as error:
            failed.append((symbol, str(error)[:120]))
            continue
        code = canonical(symbol)
        for item in history:
            day = str(item['date'])[:10]
            if day < since:
                continue
            try:
                bars.append({
                    'code': code, 'date': day,
                    'open': float(item['open']), 'high': float(item['high']),
                    'low': float(item['low']), 'close': float(item['close']),
                    'volume': float(item['volume']), 'amount': float(item['amount']),
                    'price_basis': 'raw',
                })
            except (TypeError, ValueError):
                continue
        if index % 25 == 0:
            print(f'bars: {index}/{len(ranked)} funds, {len(bars)} rows', flush=True)
    if bars:
        result = data.put_rows(BARS, bars, keys=('code', 'date'), on_conflict='skip')
        print(f'bars: {result.rows} rows written', flush=True)
    if failed:
        print(f'failed funds: {len(failed)}', flush=True)
        for symbol, error in failed[:5]:
            print(f'  {symbol}: {error}', flush=True)
    return 0 if bars else 2


if __name__ == '__main__':
    raise SystemExit(main())
