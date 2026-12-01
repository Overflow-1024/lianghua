"""Add the national-team ETF watchlist rule to the standard registry.

The runtime registry lives in the catalog's `registry` table; sources.json is
only the seed used to initialise a fresh store. This tool applies the seeded
`national_team` radar rule to an existing store through DataBus.update_registry,
so the change is auditable and idempotent.

Usage:
    LIANGHUA_MEMORY_LIMIT=1GB .venv/bin/python tools/seed_national_team_rule.py
"""
from __future__ import annotations

import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / 'src'))

from market import build_data  # noqa: E402

WATCHLIST = [
    'sh.510300', 'sh.510310', 'sz.159919', 'sh.510330',  # 沪深300
    'sh.510050',                                          # 上证50
    'sh.510500', 'sh.512500',                             # 中证500
    'sh.512100', 'sz.159845',                             # 中证1000
    'sh.588000', 'sh.588080',                             # 科创50
    'sz.159915',                                          # 创业板
]
RULE = {
    'id': 'national_team',
    'source': 'etf_daily',
    'catalogue': 'etf_catalogue',
    'codes': WATCHLIST,
    'min_amount': 1_500_000_000,
    'min_ratio': 1.3,
    'min_breadth': 5,
}


def main() -> int:
    seeded = json.loads((ROOT / 'data' / 'source' / 'registry' / 'sources.json').read_text())
    expected = next((r for r in seeded.get('radars', []) if r.get('id') == RULE['id']), None)
    if expected != RULE:
        raise SystemExit('sources.json rule differs from the tool; update one of them')

    data = build_data(ROOT)
    try:
        def change(registry):
            registry.setdefault('radars', [])
            existing = [r for r in registry['radars'] if r.get('id') == RULE['id']]
            registry['radars'] = [r for r in registry['radars'] if r.get('id') != RULE['id']]
            registry['radars'].append(dict(RULE))
            return registry

        data.update_registry(change)
        rules = [r['id'] for r in data.registry()['radars']]
        print('radars:', rules)
    finally:
        data.close()
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
