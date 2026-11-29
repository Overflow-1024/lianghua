"""Apply the declared registry to the catalog.

``data/source/registry/sources.json`` is a seed, not a runtime input: a new
provider or a ``fallback`` declared there has no effect until it is written into
``catalog.duckdb``. Only the sections present in the seed are replaced, so a
section the runtime added is left alone.

DuckDB allows a single writer, so run this while the service is stopped:

    python tools/sync_registry.py --dry-run
    python tools/sync_registry.py
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from market import DataBus
from storage import DataStore


def summarise(current, seed):
    """Report exactly what the write would change, before it changes it."""
    before = {item['id']: item for item in current.get('sources', [])}
    after = {item['id']: item for item in seed.get('sources', [])}
    lines = []
    for identity in sorted(set(after) - set(before)):
        lines.append(f'  + {identity}')
    for identity in sorted(set(before) - set(after)):
        lines.append(f'  - {identity}')
    for identity in sorted(set(before) & set(after)):
        if before[identity].get('fallback') != after[identity].get('fallback'):
            lines.append(f'  ~ {identity}.fallback '
                         f'{before[identity].get("fallback")} -> {after[identity].get("fallback")}')
    return lines


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--project', default='.')
    parser.add_argument('--dry-run', action='store_true')
    options = parser.parse_args()

    root = Path(options.project).resolve()
    seed = json.loads((root / 'data' / 'source' / 'registry' / 'sources.json').read_text())
    bus = DataBus(DataStore(root))
    current = bus.registry()

    changes = summarise(current, seed)
    print('registry 差异:' if changes else 'registry 已与 seed 一致')
    for line in changes:
        print(line)
    if options.dry_run or not changes:
        return 0

    bus.update_registry(lambda value: {**value, **seed})
    print('已写入 registry')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
