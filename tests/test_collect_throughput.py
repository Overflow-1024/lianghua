"""Collector throughput: commit granularity, the memory ceiling, compaction.

The run these cover took 5h47m for 6.4M bars while a single fetch measured
228 ms per security. Nothing was slow in isolation; the cost was in how work
was grouped and in a database configured to run out of memory instead of
spilling. Each test here pins one of those three.
"""
import os
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from collect.core import Collect
from market import build_data
from protocol import SQLQuery
from storage import DataStore


class Grouping:
    """Just enough of a collector to exercise the batch planner."""

    BATCH_ROWS = Collect.BATCH_ROWS
    _cost = staticmethod(Collect._cost)

    def batches(self, codes, size, request, missing=None, starts=None):
        return list(Collect._batches(self, codes, size, request, missing, starts))


class BatchPlanTests(unittest.TestCase):
    def test_grouping_follows_rows_not_the_number_of_securities(self):
        # 5,169 codes at 25 per commit is 207 files of ~9,500 rows. At 200,000
        # rows per commit the same work is ~33 commits, and the table stays
        # small enough for a scan to open.
        grouping = Grouping()
        grouping.BATCH_ROWS = 100
        request = {'end': '2026-11-27'}
        missing = {f'c{i}': ['2026-11-20'] * 10 for i in range(40)}
        batches = grouping.batches(list(missing), 25, request, missing)
        self.assertEqual([len(batch) for batch in batches], [10, 10, 10, 10])
        self.assertEqual({code for batch in batches for code in batch}, set(missing))

    def test_one_security_with_a_long_history_is_never_split(self):
        grouping = Grouping()
        grouping.BATCH_ROWS = 1000
        request = {'end': '2026-11-27'}
        missing = {'sh.600018': ['2026-11-20'] * 5000, 'sh.600000': ['2026-11-20']}
        batches = grouping.batches(list(missing), 25, request, missing)
        self.assertEqual(batches, [['sh.600018'], ['sh.600000']])

    def test_an_unknown_row_count_falls_back_to_the_security_cap(self):
        # No gap list and no start date: nothing to estimate from, so the old
        # behaviour -- a fixed number of securities per commit -- is right.
        grouping = Grouping()
        batches = grouping.batches([f'c{i}' for i in range(30)], 25, {'end': '2026-11-27'})
        self.assertEqual([len(batch) for batch in batches], [25, 5])

    def test_a_listing_span_becomes_a_row_estimate(self):
        # A security fetched from its listing date returns ~0.68 rows a day;
        # pretending it returns one row is what let a 14-year backfill look
        # like a cheap batch.
        request = {'end': '2026-11-27'}
        estimate = Collect._cost('sh.600000', request, None, {'sh.600000': '2013-01-01'})
        self.assertGreater(estimate, 3000)
        self.assertLess(estimate, 4000)


class MemoryCeilingTests(unittest.TestCase):
    def test_the_limit_is_half_the_machine_not_the_duckdb_default(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop('LIANGHUA_MEMORY_LIMIT', None)
            limit = DataStore._memory_limit()
        self.assertTrue(limit.endswith('GB'))
        self.assertGreaterEqual(int(limit[:-2]), 1)

    def test_an_operator_can_name_the_limit_and_a_typo_fails_loudly(self):
        with patch.dict(os.environ, {'LIANGHUA_MEMORY_LIMIT': '1500mb'}):
            self.assertEqual(DataStore._memory_limit().upper(), '1500MB')
        with patch.dict(os.environ, {'LIANGHUA_MEMORY_LIMIT': 'lots'}):
            with self.assertRaises(Exception):
                DataStore._memory_limit()

    def test_a_store_has_somewhere_to_spill(self):
        # Without a temp directory an over-limit scan raises instead of
        # slowing down, and the collector reported that as a success.
        with TemporaryDirectory() as root:
            data = build_data(Path(root))
            spill = data.scan(SQLQuery("SELECT current_setting('temp_directory') AS v")).table.to_pylist()[0]['v']
            self.assertEqual(Path(spill).resolve(), (Path(root) / 'data' / 'temp').resolve())
            limit = data.scan(SQLQuery("SELECT current_setting('memory_limit') AS v")).table.to_pylist()[0]['v']
            self.assertNotIn('128.0 GiB', limit)
            data.close()


class RepeatedReadTests(unittest.TestCase):
    """One job must not ask the same question once per security."""

    class _Data:
        def __init__(self):
            self.reads = 0

        def define(self, table):
            return None

        def calendar(self, dataset):
            self.reads += 1
            return {'sessions': ['2025-01-02'], 'coverage': []}

    def test_the_dataset_calendar_is_read_once_per_publish(self):
        from collect.methods import Methods

        data = self._Data()
        methods = Methods(data)
        for code in range(50):
            methods._stored_calendar('cn_a')
        self.assertEqual(data.reads, 1)

    def test_publishing_forgets_the_calendar_before_it_writes(self):
        # The clear has to happen first: a commit can extend the calendar, and
        # a batch that read it before the commit would carry a stale shape.
        from collect.methods import Methods

        methods = Methods(self._Data())
        methods._stored_calendar('cn_a')
        with self.assertRaises(Exception):
            methods.publish({'id': 'fixture'}, {'records': [], 'raw': []})
        self.assertEqual(methods._calendar_cache, {})

    def test_provider_calls_share_one_connection_pool(self):
        from collect import methods as module

        self.assertIs(module.session(), module.session())


class CompactionTests(unittest.TestCase):
    def test_compaction_leaves_one_file_and_the_same_rows(self):
        with TemporaryDirectory() as root:
            data = build_data(Path(root))
            rows = [{'code': 'sh.600000', 'date': f'2025-01-0{day}'} for day in range(1, 4)]
            for row in rows:
                data.put_rows('fx_bars', [row], keys=('code', 'date'),
                              updates=(), storage='parquet')
            self.assertEqual(self._files(data), 3)
            self.assertEqual(data.compact('fx_bars'), 3)
            self.assertEqual(self._files(data), 1)
            kept = data.scan(SQLQuery('SELECT code, date FROM fx_bars ORDER BY date')).table.to_pylist()
            self.assertEqual([row['date'] for row in kept], [row['date'] for row in rows])
            data.close()

    def test_a_table_that_is_already_one_file_is_left_alone(self):
        with TemporaryDirectory() as root:
            data = build_data(Path(root))
            data.put_rows('fx_bars', [{'code': 'sh.600000', 'date': '2025-01-02'}],
                          keys=('code', 'date'), updates=(), storage='parquet')
            self.assertEqual(data.compact('fx_bars'), 0)
            data.close()

    @staticmethod
    def _files(data):
        # Count what a scan would have to open, which is the point of merging.
        return len(list((data.root / 'parquet' / 'fx_bars').glob('*.parquet')))


if __name__ == '__main__':
    unittest.main()
