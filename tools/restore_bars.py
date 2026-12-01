"""Rebuild the cn_a bars lake table from the immutable raw yearly Parquet files.

Only for recovery: it drops the stale manifest entry, then writes one fresh
Parquet part through the ordinary DataBus write path. Run with the service
stopped and LIANGHUA_MEMORY_LIMIT set.
"""
from __future__ import annotations

from pathlib import Path
import sys

import duckdb

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / 'src'))

from market import build_data  # noqa: E402
from protocol import SQLQuery, TableSelect, TableWrite  # noqa: E402

TABLE = 'source_d6f5819cbf11ca7dd1be1e82'
COLUMNS = {
    'date': 'VARCHAR', 'open': 'DOUBLE', 'high': 'DOUBLE', 'low': 'DOUBLE',
    'close': 'DOUBLE', 'volume': 'DOUBLE', 'amount': 'DOUBLE', 'turn': 'DOUBLE',
    'tradestatus': 'DOUBLE', 'pctChg': 'DOUBLE', 'peTTM': 'DOUBLE',
    'pbMRQ': 'DOUBLE', 'psTTM': 'DOUBLE', 'pcfNcfTTM': 'DOUBLE', 'isST': 'DOUBLE',
    'name': 'VARCHAR', 'float_mv': 'DOUBLE', 'float_shares': 'DOUBLE',
    'total_mv': 'DOUBLE', 'pool': 'VARCHAR', 'close_hfq': 'DOUBLE',
    'adjustflag': 'VARCHAR', 'raw_page': 'BIGINT', 'code': 'VARCHAR',
}


def clear_manifest() -> None:
    catalog = ROOT / 'data' / 'catalog.duckdb'
    con = duckdb.connect(':memory:', config={
        'memory_limit': '1GB', 'temp_directory': str(ROOT / 'data' / 'temp'),
        'threads': '2', 'preserve_insertion_order': 'false',
    })
    try:
        con.execute("ATTACH '" + str(catalog).replace("'", "''") + "' AS lake")
        con.execute('DELETE FROM lake.main._files WHERE table_name = ?', [TABLE])
    finally:
        con.close()


def main() -> int:
    clear_manifest()
    data = build_data(ROOT)
    paths = sorted((ROOT / 'data' / 'source' / 'cn_a' / 'daily').glob('*.parquet'))
    if not paths:
        raise SystemExit('no raw yearly Parquet files found')
    literals = ', '.join("'" + str(path).replace("'", "''") + "'" for path in paths)
    projection = ', '.join(
        f'CAST("{column}" AS {sql}) AS "{column}"' for column, sql in COLUMNS.items())
    select = TableSelect(
        f'SELECT {projection} FROM read_parquet([{literals}], union_by_name=true)')
    result = data.write(TableWrite(TABLE, select, on_conflict='reject'))
    print(f'restored {result.rows} bars rows', flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
