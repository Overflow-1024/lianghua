"""Merge a table's Parquet files back into one.

Every commit writes one file, which is what keeps a batch write cheap; the
cost moves to every later read. The bars table reached 1,776 files of ~9,500
rows each, and a scan had to open all of them. This is the other half of that
trade -- run it after a backfill, not during one.

DuckDB allows a single writer, so run this while the service is stopped:

    python tools/compact.py --dry-run
    python tools/compact.py cn_a
"""
from __future__ import annotations

import argparse
from pathlib import Path

from market import DataBus, table_name
from storage import DataStore


def inventory(root):
    """Files per table, counted on disk: what a scan would have to open."""
    folder = root / 'data' / 'parquet'
    return sorted(((path.name, len(list(path.glob('*.parquet'))))
                   for path in folder.iterdir() if path.is_dir()),
                  key=lambda item: item[1], reverse=True)


def resolve(root, target):
    """A name that exists on disk is the name; anything else is a source id.

    ``cn_a`` is an identity whose rows live in a hashed table, while
    ``run_equity`` is a table already. Guessing one shape for both silently
    compacted the wrong relation, so look first.
    """
    if (root / 'data' / 'parquet' / target).is_dir():
        return target
    return table_name(f'{target}/bars')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('targets', nargs='*',
                        help='table names (run_equity), or a source identity (cn_a) for its bars table')
    parser.add_argument('--project', default='.')
    parser.add_argument('--dry-run', action='store_true')
    options = parser.parse_args()

    root = Path(options.project).resolve()
    crowded = [item for item in inventory(root) if item[1] > 1]
    if not crowded:
        print('所有表都只有一个文件，无需合并')
        return 0

    print('文件数 > 1 的表:')
    for name, files in crowded:
        print(f'  {name}: {files} 个文件')

    if not options.targets:
        print('\n未指定目标。加表名或来源标识（如 cn_a）再执行。')
        return 0
    if options.dry_run:
        return 0

    bus = DataBus(DataStore(root))
    for target in options.targets:
        name = resolve(root, target)
        before = bus.compact(name)
        print(f'{name}: {before} 个文件 -> 1' if before else f'{name}: 已是单文件')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
