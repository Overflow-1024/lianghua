"""One-time repair: collapse the bars table onto one security identity.

The store keys securities by market-qualified code (``sh.600000``) and every
other table already speaks that language.  The bars table does not: a legacy
bulk import wrote 12.5M rows under bare six-digit codes (``600000``) for
2013-01-04..2026-09-18, while the Sina collector wrote the same securities
again as ``sh.600000`` from 2026-01-05.  Two key spaces for one security means
the store reports 11,003 securities instead of 5,528, and every count, coverage
check and backtest sees each stock twice with half its history on each side.

This rewrites the one parquet part under the canonical key, keeping the
qualified row wherever both exist (it is the one the collector and the fact
tables agree on), then swaps the manifest row so the view points at the new
file.  Idempotent: a second run finds nothing to collapse.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.storage import DataStore, file_digest, literal, quote  # noqa: E402

CANON = """CASE WHEN code LIKE '%.%' THEN code
     WHEN code LIKE '6%' THEN 'sh.' || code
     WHEN code LIKE '0%' OR code LIKE '3%' THEN 'sz.' || code END"""


def bars_table(store) -> str:
    """The parquet table that holds bars, found by shape rather than by name."""
    rows = store._connection.execute(
        "SELECT f.table_name, sum(f.row_count) AS n FROM lake.main._files f "
        "GROUP BY 1 ORDER BY n DESC").fetchall()
    for name, _count in rows:
        columns = [row[0] for row in store._connection.execute(
            f'DESCRIBE SELECT * FROM lake.main.{quote(name)}').fetchall()]
        if {'code', 'date', 'open', 'close'} <= set(columns):
            return name
    raise SystemExit('no parquet table looks like bars')


def stats(connection, source: str) -> dict:
    one = lambda sql: connection.execute(sql).fetchone()  # noqa: E731
    total, = one(f'SELECT count(*) FROM {source}')
    duplicate, = one(
        f'SELECT count(*) FROM (SELECT 1 FROM {source} GROUP BY code, date '
        f'HAVING count(*) > 1)')
    bare, = one(f"SELECT count(*) FROM {source} WHERE code NOT LIKE '%.%'")
    return {'rows': total, 'duplicate_keys': duplicate, 'bare_rows': bare}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('--apply', action='store_true', help='write the repair')
    parser.add_argument('--keep-backup', action='store_true')
    args = parser.parse_args(argv)

    os.environ.setdefault('LIANGHUA_MEMORY_LIMIT', '2GB')
    store = DataStore(ROOT)
    connection = store._connection
    table = bars_table(store)
    definition = json.loads(connection.execute(
        'SELECT definition FROM lake.main._tables WHERE name = ?', [table]).fetchone()[0])
    files = [row[0] for row in connection.execute(
        'SELECT path FROM lake.main._files WHERE table_name = ?', [table]).fetchall()]
    source = f'read_parquet({", ".join(map(literal, files))})'
    print(f'table {table}: {len(files)} part(s)')
    print('before', stats(connection, source))

    connection.execute(f'CREATE OR REPLACE TEMP TABLE dup AS '
                       f'SELECT DISTINCT code || \'|\' || date AS k FROM {source} '
                       f"WHERE code LIKE '%.%'")
    keys, = connection.execute('SELECT count(*) FROM dup').fetchone()
    print(f'qualified keys {keys:,}')

    target = ROOT / 'data' / 'parquet' / table / ('part-' + uuid4().hex + '.parquet')
    target.parent.mkdir(parents=True, exist_ok=True)
    if not args.apply:
        expected, = connection.execute(
            f'SELECT count(*) FROM {source} WHERE ({CANON}) IS NOT NULL '
            f"AND (code LIKE '%.%' OR ({CANON}) || '|' || date NOT IN (SELECT k FROM dup))"
        ).fetchone()
        print(f'would keep {expected:,} rows; re-run with --apply')
        store.close()
        return 0

    backup = ROOT / 'data' / 'temp' / ('bars-backup-' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S') + '.parquet')
    backup.parent.mkdir(parents=True, exist_ok=True)
    print(f'backup -> {backup}')
    for index, path in enumerate(files):
        if index == 0:
            shutil.copy2(path, backup)
        else:
            shutil.copy2(path, backup.with_suffix(f'.{index}.parquet'))

    print(f'writing {target}')
    connection.execute(
        f'COPY (SELECT * EXCLUDE (canon, key) REPLACE (canon AS code) FROM ('
        f'  SELECT *, {CANON} AS canon, ({CANON}) || \'|\' || date AS key FROM {source}'
        f') WHERE canon IS NOT NULL '
        f"AND (code LIKE '%.%' OR key NOT IN (SELECT k FROM dup))) "
        f'TO {literal(str(target))} (FORMAT PARQUET, COMPRESSION ZSTD)')

    written, = connection.execute(
        f'SELECT count(*) FROM read_parquet({literal(str(target))})').fetchone()
    print(f'written {written:,} rows, {target.stat().st_size / 1e6:.0f} MB')

    with store.transaction():
        connection.execute('DELETE FROM lake.main._files WHERE table_name = ?', [table])
        connection.execute('INSERT INTO lake.main._files VALUES (?, ?, ?, ?, ?, ?)',
                           [table, str(target), written, target.stat().st_size,
                            file_digest(target), datetime.now(timezone.utc).isoformat()])
        store._render(table, definition['columns'])

    print('after', stats(connection, f'lake.main.{quote(table)}'))
    for path in files:
        Path(path).unlink(missing_ok=True)
    report = store.verify(table)
    print('verify', report)
    if not args.keep_backup:
        for item in backup.parent.glob(backup.stem + '*.parquet'):
            item.unlink(missing_ok=True)
        print('backup removed after verification')
    store.close()
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
