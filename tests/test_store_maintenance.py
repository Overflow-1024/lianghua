"""Open repairs; compaction and the audit are explicit.

Opening the store used to read every Parquet part and group every logical key
of every table. On eighteen million bars that is startup spent under the write
lock re-proving what the commit that wrote the rows already proved, and the
collector never merged the parts those commits produced. These pin both halves
of that split: what open still guarantees, and what moved behind a command.
"""
import threading
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

from market import build_data
from protocol import SQLQuery
from storage import DataStore


class CompactionTests(unittest.TestCase):
    def test_finished_threads_release_their_read_connections(self):
        with TemporaryDirectory() as root:
            store = DataStore(root)
            try:
                observed = []
                def read():
                    observed.append(store._cursor().execute('SELECT 1').fetchone())
                worker = threading.Thread(target=read)
                worker.start()
                worker.join()
                self.assertEqual(observed, [(1,)])
                self.assertEqual(len(store._cursors), 0)
            finally:
                store.close()

    def test_a_table_past_the_threshold_is_merged_and_says_what_it_rewrote(self):
        with TemporaryDirectory() as root:
            data = build_data(Path(root))
            for day in range(1, 4):
                data.put_rows('fx_bars', [{'code': 'sh.600000', 'date': f'2025-01-0{day}'}],
                              keys=('code', 'date'), updates=(), storage='parquet')
            self.assertEqual(self._parts(data), 3)
            self.assertEqual(data.compact_bulk(threshold=2), {'fx_bars': 3})
            self.assertEqual(self._parts(data), 1)
            rows = data.scan(SQLQuery('SELECT date FROM fx_bars ORDER BY date')).table.to_pylist()
            self.assertEqual([row['date'] for row in rows],
                             ['2025-01-01', '2025-01-02', '2025-01-03'])
            data.close()

    def test_a_table_within_the_threshold_is_left_alone(self):
        # The threshold is what makes "compact at every job boundary" cheap:
        # a table that only ever grows one part per commit is not rewritten on
        # every commit, but once every ``threshold`` of them.
        with TemporaryDirectory() as root:
            data = build_data(Path(root))
            for day in range(1, 3):
                data.put_rows('fx_bars', [{'code': 'sh.600000', 'date': f'2025-01-0{day}'}],
                              keys=('code', 'date'), updates=(), storage='parquet')
            self.assertEqual(self._parts(data), 2)
            self.assertEqual(data.compact_bulk(threshold=8), {})
            self.assertEqual(self._parts(data), 2)
            data.close()

    @staticmethod
    def _parts(data):
        return len(list((data.root / 'parquet' / 'fx_bars').glob('*.parquet')))


class OpenIsNotAnAuditTests(unittest.TestCase):
    def test_a_drifted_row_count_opens_but_verify_refuses_it(self):
        # A manifest that disagrees with disk is a real fault, but finding it
        # is not what opening is for: the service, the collector and a backtest
        # each pay for it, and each pays in full-table reads.
        with TemporaryDirectory() as root:
            data = build_data(Path(root))
            data.put_rows('fx_bars', [{'code': 'sh.600000', 'date': '2025-01-02'}],
                          keys=('code', 'date'), updates=(), storage='parquet')
            data.close()

            catalog = Path(root) / 'data' / 'catalog.duckdb'
            connection = duckdb.connect(str(catalog))
            connection.execute('UPDATE _files SET row_count = row_count + 7')
            connection.close()

            reopened = DataStore(Path(root))
            try:
                with self.assertRaises(Exception) as caught:
                    reopened.verify()
                self.assertEqual(getattr(caught.exception, 'code', None), 'data_corrupt')
            finally:
                reopened.close()

    def test_verify_counts_the_parts_it_checked(self):
        with TemporaryDirectory() as root:
            data = build_data(Path(root))
            for day in range(1, 4):
                data.put_rows('fx_bars', [{'code': 'sh.600000', 'date': f'2025-01-0{day}'}],
                              keys=('code', 'date'), updates=(), storage='parquet')
            self.assertEqual(data.verify('fx_bars'), 3)
            data.close()


if __name__ == '__main__':
    unittest.main()
