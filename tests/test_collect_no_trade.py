"""Historical state evidence remains readable without coupling ordinary collection to it."""
import tempfile
import unittest
from datetime import date
from pathlib import Path

from collect.methods import Methods
from market import build_data, table_name
from protocol import Filter, TableQuery
from tests.history_fixture import make_snapshot


class NoTradeTests(unittest.TestCase):
    def test_bound_evidence_closes_only_the_sessions_bars_do_not_cover(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            make_snapshot(root, symbols=('600003',))
            bus = build_data(root)
            try:
                methods = Methods(bus, {})
                bars = bus.source('fixture', 'bars')[5:]
                bus.delete(TableQuery(bars, (Filter('code', 'eq', 'sh.600003'),
                                             Filter('date', 'eq', '2020-02-03'))))
                query = lambda: methods.daily_coverage(
                    'fixture', ('sh.600003',), date(2020, 1, 31), date(2020, 2, 3), ('close',))
                self.assertFalse(query()['complete'])

                name = table_name('fixture/no_trade')
                bus.put_rows(name, [{'code': 'sh.600003', 'start': '2020-01-31',
                                     'end': '2020-02-03'}], keys=('code', 'start', 'end'))
                bus.bind('fixture', 'no_trade', 'lake:' + name)
                self.assertTrue(query()['complete'])
            finally:
                bus.close()

    def test_sina_daily_records_interior_suspensions_and_skips_zero_ohlc_stubs(self):
        from unittest.mock import patch
        from collect.methods import SinaDaily

        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            make_snapshot(root, symbols=('600003',))
            bus = build_data(root)
            try:
                bus.save_calendar('fixture', {
                    'sessions': ['2024-10-28', '2024-10-29', '2024-11-06', '2024-11-12'],
                    'coverage': [{'start': '2024-10-28', 'end': '2024-11-12'}],
                })
                source = {'id': 'daily', 'method': 'sina_daily', 'data_type': 'daily',
                          'storage_id': 'fixture', 'dataset_id': 'fixture', 'calendar': 'calendar.json'}
                decoded = [
                    {'date': '2024-10-28T00:00:00.000Z', 'open': 20.6, 'high': 20.95, 'low': 20.09,
                     'close': 20.92, 'volume': 1000, 'amount': 20600},
                    {'date': '2024-11-06T00:00:00.000Z', 'open': 0, 'high': 0, 'low': 0,
                     'close': 20.92, 'volume': 0, 'amount': 0},
                    {'date': '2024-11-12T00:00:00.000Z', 'open': 25.1, 'high': 25.1, 'low': 25.1,
                     'close': 25.1, 'volume': 1000, 'amount': 25100},
                ]
                methods = Methods(bus)
                with patch.object(SinaDaily, 'decode', return_value=decoded), \
                     patch.object(SinaDaily, 'get', return_value='raw'):
                    packet = methods.fetch(source, {'codes': ['sh.600003'],
                                                    'start': '2024-10-28', 'end': '2024-11-12'})
                self.assertEqual([r['date'] for r in packet['records']], ['2024-10-28', '2024-11-12'])
                self.assertEqual(packet['no_trade'],
                                 [{'code': 'sh.600003', 'start': '2024-10-29', 'end': '2024-11-06'}])
                methods.publish(source, packet)
                self.assertEqual(methods.pending_days(
                    source, ['sh.600003'], start='2024-10-28', end='2024-11-12'), {})
            finally:
                bus.close()
