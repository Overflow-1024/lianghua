"""Audit the lake against its manifest: row counts and logical keys.

Opening a store used to do this. It read every Parquet part and grouped every
logical key of every table, which on eighteen million bars is minutes of
startup spent under the write lock re-proving what the commit that wrote those
rows already proved. Open now repairs -- a stray file left by a dead commit, a
manifest entry whose file is gone -- and this is the audit, on demand.

DuckDB allows a single writer per file, so run this while the service is
stopped:

    python tools/verify.py
    python tools/verify.py cn_a
"""
from __future__ import annotations

import argparse
from pathlib import Path

from compact import resolve
from market import DataBus
from storage import DataStore


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('targets', nargs='*',
                        help='table names (run_equity), or a source identity (cn_a) for its bars table')
    parser.add_argument('--project', default='.')
    options = parser.parse_args()

    root = Path(options.project).resolve()
    bus = DataBus(DataStore(root))
    total = 0
    for target in options.targets or [None]:
        name = None if target is None else resolve(root, target)
        parts = bus.verify(name)
        total += parts
        print(f'{name or "全部 parquet 表"}: {parts} 个分片校验通过')
    print(f'共 {total} 个分片，行数与逻辑键均与清单一致')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
