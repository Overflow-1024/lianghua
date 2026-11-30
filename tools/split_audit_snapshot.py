"""Move a snapshot's hashes and pages out of its document and into columns.

The audit log held everything a snapshot is and everything it says in one JSON
value. A document is read whole, so asking about one record read every page
stored beside it — 10.1 GiB over 17,016 rows, one of them 32 MB. Column
pruning cannot help a value that has no columns.

Run with the service stopped: it rewrites the table. The old one is renamed,
not dropped, so a failed run leaves the data where it was.
"""
import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / 'src'))

from collect.methods import AUDIT_COLUMNS, _audit_page, _audit_time, audit_table  # noqa: E402
from market import DataBus  # noqa: E402
from storage import DataStore  # noqa: E402

LEGACY = 'collection_audit_legacy'
BATCH_BYTES = 64 << 20
PAGE = 8


def rename(store, source, target):
    store._connection.execute(f'ALTER TABLE lake.main."{source}" RENAME TO "{target}"')
    store._connection.execute('UPDATE lake.main._tables SET name=? WHERE name=?', [target, source])


def transform(identifier, document):
    """One audit document as a row: the document minus what became columns."""
    value = json.loads(document)
    raw = value.get('raw') if isinstance(value.get('raw'), list) else []
    incoming = value.get('incoming') if isinstance(value.get('incoming'), list) else []
    rest = {key: item for key, item in value.items()
            if not (key == 'raw' and isinstance(item, list))
            and not (key == 'incoming' and isinstance(item, list))}
    return {
        'id': identifier,
        'settings': json.dumps(rest, ensure_ascii=False, sort_keys=True,
                               separators=(',', ':'), allow_nan=False),
        'collected_at': _audit_time(value.get('collected_at')),
        'digests': [entry.get('record_hash') if isinstance(entry, dict) else None
                    for entry in incoming],
        'previous': [entry.get('previous_record_hash') if isinstance(entry, dict) else None
                     for entry in incoming],
        'page_index': [entry.get('raw_page') if isinstance(entry, dict)
                       and type(entry.get('raw_page')) is int else None for entry in incoming],
        'pages': [_audit_page(page) for page in raw],
    }


def batch(rows):
    return pa.table({
        'id': pa.array([row['id'] for row in rows], pa.string()),
        'settings': pa.array([row['settings'] for row in rows], pa.string()),
        'collected_at': pa.array([row['collected_at'] for row in rows], pa.timestamp('us')),
        'digests': pa.array([row['digests'] for row in rows], pa.list_(pa.string())),
        'previous': pa.array([row['previous'] for row in rows], pa.list_(pa.string())),
        'page_index': pa.array([row['page_index'] for row in rows], pa.list_(pa.int64())),
        'pages': pa.array([row['pages'] for row in rows], pa.list_(pa.string())),
    })


def append(connection, rows):
    """Insert a batch without asking the whole table whether it is allowed.

    ``put_rows`` refuses a duplicate key by anti-joining the batch against every
    stored row, and refuses a conflicting value by comparing immutable columns
    of every stored row. On a ten gigabyte table that is a full scan per batch:
    measured at fourteen seconds for eight rows, and growing as the table did.
    The keys here are freshly generated UUIDs, so there is nothing to check.
    """
    connection.register('_migrated', batch(rows))
    try:
        connection.execute('INSERT INTO lake.main.collection_audit BY NAME '
                           'SELECT * FROM _migrated')
    finally:
        connection.unregister('_migrated')


def main():
    parser = argparse.ArgumentParser()
    # DataStore appends 'data' itself, so the argument is the project root.
    parser.add_argument('--root', default='.')
    parser.add_argument('--limit', type=int, default=0)
    parser.add_argument('--keep', action='store_true',
                        help='leave the legacy table in place for checking by hand')
    parser.add_argument('--resume', action='store_true',
                        help='continue from an interrupted run that already renamed the table')
    arguments = parser.parse_args()

    store = DataStore(Path(arguments.root))
    data = DataBus(store)
    connection = store._connection
    # A batch is larger than the 16 MiB checkpoint threshold, so DuckDB
    # checkpointed on every commit -- rewriting the whole ten gigabyte table
    # instead of appending to it. The run degraded from 0.08s to 100s a row,
    # which is quadratic and looks like a hang. Append to the write-ahead log
    # and checkpoint once, at the end.
    connection.execute('SET debug_skip_checkpoint_on_commit=true')
    try:
        if not arguments.resume:
            if connection.execute("SELECT count(*) FROM lake.main._tables WHERE name=?",
                                  [LEGACY]).fetchone()[0]:
                raise SystemExit(f'{LEGACY} already exists: rerun with --resume, or drop it first')
            rename(store, 'collection_audit', LEGACY)
        store.define(audit_table())

        # One point read per key, measured at 0.4ms a row over this table. A
        # cursor is not an option: DuckDB buffers the entire result before
        # Python sees the first row. A rowid range is worse still — nothing
        # indexes a rowid, so every page rescans.
        done = {row[0] for row in connection.execute(
            'SELECT id FROM lake.main.collection_audit').fetchall()}
        identifiers = [row[0] for row in connection.execute(
            f'SELECT id FROM lake.main."{LEGACY}"').fetchall()]
        todo = [identifier for identifier in identifiers if identifier not in done]
        print(f'{len(done)} already migrated, {len(todo)} to go', flush=True)

        held, weight, migrated, seen = [], 0, 0, 0
        for identifier in todo:
            seen += 1
            document = connection.execute(
                f'SELECT settings FROM lake.main."{LEGACY}" WHERE id=?',
                [identifier]).fetchone()[0]
            held.append(transform(identifier, document))
            weight += len(document)
            del document
            if weight >= BATCH_BYTES:
                append(connection, held)
                migrated, held, weight = migrated + len(held), [], 0
                print(f'  {seen} read, {migrated} written', flush=True)
        if held:
            append(connection, held)
            migrated += len(held)
        print(f'migrated {migrated} rows, read {seen}', flush=True)
        connection.execute('CHECKPOINT lake')
        print('checkpointed', flush=True)

        if arguments.limit or arguments.keep:
            return 0
        total, snapshots = connection.execute(
            'SELECT count(*), count(collected_at) FROM lake.main.collection_audit').fetchone()
        if total != seen:
            raise SystemExit(f'row count differs: {total} written, {seen} read')
        print(f'verified {total} rows, {snapshots} with a snapshot clock', flush=True)
        connection.execute(f'DROP TABLE lake.main."{LEGACY}"')
        connection.execute('DELETE FROM lake.main._tables WHERE name=?', [LEGACY])
        connection.execute('CHECKPOINT lake')
        print('legacy table dropped, catalog checkpointed', flush=True)
    finally:
        store.close()
    return 0


if __name__ == '__main__':
    sys.exit(main())
