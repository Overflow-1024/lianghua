"""Radar comparisons use independent sessions and actual observation times."""
from contextlib import closing
from datetime import datetime, timedelta, timezone
import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from market import build_data
from radar import Radar, turnover

NOW = datetime(2026, 11, 20, 2, 30, tzinfo=timezone.utc)
SESSIONS = ['2026-11-13', '2026-11-16', '2026-11-17', '2026-11-18', '2026-11-19', '2026-11-20']


def quotes():
    return [{'code': 'sh.510999', 'data_at': day + 'T02:30:00+00:00',
             'price': 2, 'amount': 100, 'volume': 50} for day in SESSIONS[:-1]]


class RadarTests(unittest.TestCase):
    def score(self, rows, now=NOW):
        return turnover(rows, now, sessions=SESSIONS, timezone_name='Asia/Shanghai')

    def test_same_time_prior_sessions_detect_threefold_turnover(self):
        result = self.score([*quotes(), {'data_at': NOW.isoformat(), 'amount': 300}])
        self.assertEqual((result['status'], result['ratio'], result['baseline'], result['samples']),
                         ('surge', 3, 100, 5))

    def test_many_quotes_from_one_session_are_only_one_sample(self):
        rows = [{**quotes()[0], 'data_at': (NOW - timedelta(days=1, minutes=n)).isoformat()}
                for n in range(5)]
        result = self.score([*rows, {'data_at': NOW.isoformat(), 'amount': 300}])
        self.assertEqual((result['status'], result['samples'], result['ratio']),
                         ('insufficient', 1, None))

    def test_later_intraday_observations_and_other_times_are_excluded(self):
        rows = [{**row, 'data_at': (datetime.fromisoformat(row['data_at']) + timedelta(minutes=1)).isoformat()}
                for row in quotes()]
        result = self.score([*rows, {'data_at': NOW.isoformat(), 'amount': 300}])
        self.assertEqual((result['samples'], result['ratio']), (0, None))

    def test_weekends_and_samples_outside_session_window_are_excluded(self):
        rows = [*quotes(), {'data_at': '2026-11-15T02:30:00+00:00', 'amount': 1},
                {'data_at': NOW.isoformat(), 'amount': 300}]
        result = turnover(rows, NOW, sessions=SESSIONS, timezone_name='Asia/Shanghai',
                          window_days=3, min_samples=3)
        self.assertEqual((result['samples'], result['baseline']), (3, 100))

    def test_zero_baseline_missing_values_and_old_values_have_explicit_states(self):
        self.assertEqual(self.score([])['status'], 'unavailable')
        zero = [{**row, 'amount': 0} for row in quotes()]
        result = self.score([*zero, {'data_at': NOW.isoformat(), 'amount': 300}])
        self.assertEqual((result['status'], result['ratio']), ('insufficient', None))
        result = self.score([*quotes(), {'data_at': NOW.isoformat(), 'amount': 300}],
                            NOW + timedelta(minutes=10))
        self.assertEqual(result['status'], 'stale')

    def test_timezone_equivalence_and_invalid_observations(self):
        rows = [*quotes(), {'data_at': '2026-11-20T10:30:00+08:00', 'amount': 300}]
        self.assertEqual(self.score(rows)['ratio'], 3)
        for item in ({'data_at': '2026-11-20T10:30:00', 'amount': 100},
                     {'data_at': (NOW + timedelta(minutes=1)).isoformat(), 'amount': 100},
                     {'data_at': NOW.isoformat(), 'amount': float('nan')}):
            with self.subTest(item=item), self.assertRaises(ValueError):
                self.score([item])

    def test_module_reads_configured_standard_sources_and_queries_names(self):
        with TemporaryDirectory() as folder, closing(build_data(Path(folder))) as data:
            rule = {'id': 'turnover', 'source': 'snapshots', 'catalogue': 'securities',
                    'name_field': 'name', 'timezone': 'Asia/Shanghai', 'window_days': 20,
                    'min_samples': 5, 'threshold': 3, 'tolerance_seconds': 300,
                    'calendar': 'calendar:test'}
            data.update_registry(lambda _: {'sources': [
                {'id': 'snapshots'}, {'id': 'securities'},
                {'id': 'etf_catalogue', 'storage_id': 'securities'},
            ], 'radars': [rule, {'id': 'national_team', 'source': 'etf_daily',
                                  'codes': ['sh.510300'], 'min_ratio': 3}]})
            data.save_calendar('test', {'sessions': SESSIONS,
                'coverage': [{'start': SESSIONS[0], 'end': SESSIONS[-1]}]})
            data.put_rows('catalogue', [{'code': 'sh.510999', 'name': 'Example ETF'},
                                       {'code': 'sz.159888', 'name': 'Other fund'}], keys=('code',))
            data.bind('securities', 'records', 'lake:catalogue')
            history = quotes()
            history[0]['data_at'] = SESSIONS[0] + 'T02:27:00+00:00'
            history.append({**history[0], 'data_at': SESSIONS[0] + 'T02:29:00+00:00',
                            'amount': None})
            data.put_rows('observations', [*history, {'code': 'sh.510999',
                'data_at': NOW.isoformat(), 'price': 2, 'amount': 300, 'volume': 150}],
                keys=('code', 'data_at'))
            data.put_rows('observations', [
                {'code': 'sh.510999', 'data_at': (NOW + timedelta(minutes=1)).isoformat(),
                 'price': 2, 'amount': 999, 'volume': 150},
                {'code': 'sh.510999', 'data_at': '2026-11-15T01:00:00+00:00',
                 'price': 2, 'amount': 999, 'volume': 150},
            ], keys=('code', 'data_at'))
            data.bind('snapshots', 'records', 'lake:observations')
            radar = Radar(data)
            with patch('radar.datetime') as clock:
                clock.now.return_value = NOW
                clock.fromisoformat.side_effect = datetime.fromisoformat
                clock.combine.side_effect = datetime.combine
                radar.handle('radar.scan', {})
                result = radar.handle('radar.scan', {'q': 'EXAMPLE'})
            status = radar.console()[0]
            self.assertEqual(status['label'], '国家队雷达')
            # This fixture registers national_team but binds no daily bars, so
            # the radar has never scanned — warn, not a false "no signal" idle.
            self.assertEqual(status['level'], 'warn')
            self.assertEqual(len(result['items']), 1)
            self.assertEqual(result['items'][0]['ratio'], 3)
            with self.assertRaises(ValueError):
                Radar(data).handle('radar.scan', {'q': 3})

    def test_daily_flow_reports_fund_day_and_turnover_against_its_own_baseline(self):
        with TemporaryDirectory() as folder, closing(build_data(Path(folder))) as data:
            days = [f'2026-11-{day:02d}' for day in range(10, 21)]
            data.update_registry(lambda _: {'sources': [
                {'id': 'etf_daily', 'storage_id': 'daily_src'},
                {'id': 'etf_catalogue'},
            ], 'radars': []})
            data.put_rows('catalogue', [{'code': 'sh.510300', 'code_name': '沪深300ETF'}],
                          keys=('code',))
            data.bind('etf_catalogue', 'records', 'lake:catalogue')
            data.put_rows('daily_bars', [
                {'code': 'sh.510300', 'date': day,
                 'amount': 100_000_000 if day != days[-1] else 400_000_000}
                for day in days], keys=('code', 'date'))
            data.bind('daily_src', 'bars', 'lake:daily_bars')
            radar = Radar(data)
            flow = radar.handle('radar.flow', {'limit': 10, 'min_amount': 0})
            self.assertEqual(flow['available'], True)
            self.assertEqual(len(flow['items']), 1)
            item = flow['items'][0]
            self.assertEqual((item['date'], item['code'], item['name']),
                             (days[-1], 'sh.510300', '沪深300ETF'))
            self.assertEqual((item['amount'], item['baseline'], item['ratio']),
                             (400_000_000, 100_000_000, 4))
            console = radar.console()[0]
            self.assertEqual(console['label'], '国家队雷达')
            self.assertEqual(console['level'], 'ok')
            self.assertIn({'label': '信号日期', 'value': days[-1]}, console['facts'])

    def test_daily_flow_watchlist_excludes_non_core_funds(self):
        with TemporaryDirectory() as folder, closing(build_data(Path(folder))) as data:
            days = [f'2026-11-{day:02d}' for day in range(10, 21)]
            data.update_registry(lambda _: {'sources': [
                {'id': 'etf_daily', 'storage_id': 'daily_src'},
                {'id': 'etf_catalogue'},
            ], 'radars': [{'id': 'national_team', 'source': 'etf_daily',
                           'codes': ['sh.510300']}]})
            data.put_rows('catalogue', [
                {'code': 'sh.510300', 'code_name': '沪深300ETF'},
                {'code': 'sh.511060', 'code_name': '5年地方债ETF'},
            ], keys=('code',))
            data.bind('etf_catalogue', 'records', 'lake:catalogue')
            data.put_rows('daily_bars', [
                {'code': code, 'date': day,
                 'amount': 100_000_000 if day != days[-1] else 400_000_000}
                for code in ('sh.510300', 'sh.511060') for day in days
            ], keys=('code', 'date'))
            data.bind('daily_src', 'bars', 'lake:daily_bars')
            flow = Radar(data).handle('radar.flow', {'limit': 10, 'min_amount': 0})
            self.assertEqual([item['code'] for item in flow['items']], ['sh.510300'])

    def test_daily_flow_uses_breadth_not_single_fund_multiple(self):
        """A basket surging together is the signal; one thin fund spiking is noise.

        Mirrors 2026-11-27: every core fund's baseline was lifted by sustained
        buying, so real record turnover showed only 1.7x while a thin fund on a
        quiet day spiked 12x. Breadth separates the two without a ratio cutoff.
        """
        with TemporaryDirectory() as folder, closing(build_data(Path(folder))) as data:
            days = [f'2026-11-{day:02d}' for day in range(10, 21)]
            codes = ['sh.510300', 'sh.510050', 'sh.510500', 'sh.588000', 'sh.159915']
            data.update_registry(lambda _: {'sources': [
                {'id': 'etf_daily', 'storage_id': 'daily_src'},
                {'id': 'etf_catalogue'},
            ], 'radars': [{'id': 'national_team', 'source': 'etf_daily',
                           'codes': codes, 'min_ratio': 1.3,
                           'min_amount': 1_500_000_000, 'min_breadth': 3}]})
            data.put_rows('catalogue', [
                {'code': code, 'code_name': f'基金{code[-6:]}'} for code in codes],
                keys=('code',))
            data.bind('etf_catalogue', 'records', 'lake:catalogue')
            bars = []
            for code in codes:
                for day in days:
                    # Baseline already high from sustained buying (30亿), so a
                    # real basket surge to 45亿 is only 1.5x but large in absolute
                    # terms — exactly the 11-27 shape that a 3x rule missed.
                    amount = 3_000_000_000
                    if day == days[-1]:
                        amount = 4_500_000_000  # all five surge together
                    # 11-18: one fund spikes to 12亿 on a quiet day = 40x, but
                    # alone. A ratio rule fires here; breadth correctly ignores it.
                    if day == days[-3] and code == codes[-1]:
                        amount = 12_000_000_000
                    bars.append({'code': code, 'date': day, 'amount': amount})
            data.put_rows('daily_bars', bars, keys=('code', 'date'))
            data.bind('daily_src', 'bars', 'lake:daily_bars')
            radar = Radar(data)
            flow = radar.handle('radar.flow', {'limit': 50})
            # Only the synchronized day qualifies; the lone 12x spike is excluded.
            self.assertEqual(flow['as_of'], days[-1])
            self.assertEqual(len(flow['items']), 5)
            self.assertTrue(all(item['date'] == days[-1] for item in flow['items']))
            self.assertTrue(all(item['active_count'] == 5 for item in flow['items']))
            self.assertLess(max(item['ratio'] for item in flow['items']), 2)

    def test_flow_exposes_watermark_so_clear_is_not_confused_with_unscanned(self):
        """A quiet radar must say 'scanned through W, no signal', not look idle.

        The 2026-11-27 question — is that no national team, or has scanning not
        started? — is only answerable when the data watermark travels with the
        signal date. Three explicit states: signal / clear / unavailable.
        """
        with TemporaryDirectory() as folder, closing(build_data(Path(folder))) as data:
            days = [f'2026-11-{day:02d}' for day in range(24, 31)]
            data.update_registry(lambda _: {'sources': [
                {'id': 'etf_daily', 'storage_id': 'daily_src'},
                {'id': 'etf_catalogue'},
            ], 'radars': []})
            data.put_rows('catalogue', [{'code': 'sh.510300', 'code_name': '沪深300ETF'}],
                          keys=('code',))
            data.bind('etf_catalogue', 'records', 'lake:catalogue')
            data.put_rows('daily_bars', [
                {'code': 'sh.510300', 'date': day, 'amount': 100_000_000}
                for day in days], keys=('code', 'date'))
            data.bind('daily_src', 'bars', 'lake:daily_bars')
            radar = Radar(data)
            # No fund surges -> clear, but the watermark proves it was scanned.
            flow = radar.handle('radar.flow', {'min_amount': 0, 'min_ratio': 1.5})
            self.assertEqual(flow['state'], 'clear')
            self.assertEqual(flow['as_of'], None)
            self.assertEqual(flow['watermark'], days[-1])
            self.assertEqual(flow['items'], [])
            status = radar.console()[0]
            self.assertIn({'label': '数据水位', 'value': days[-1]}, status['facts'])
            self.assertEqual(status['level'], 'idle')
            self.assertIn(days[-1], status['summary'])

    def test_flow_watermark_advances_past_the_last_signal(self):
        """Signal on 11-27 with data through 11-30: watermark stays at 11-30."""
        with TemporaryDirectory() as folder, closing(build_data(Path(folder))) as data:
            days = [f'2026-11-{day:02d}' for day in range(10, 31)]
            data.update_registry(lambda _: {'sources': [
                {'id': 'etf_daily', 'storage_id': 'daily_src'},
                {'id': 'etf_catalogue'},
            ], 'radars': []})
            data.put_rows('catalogue', [{'code': 'sh.510300', 'code_name': '沪深300ETF'}],
                          keys=('code',))
            data.bind('etf_catalogue', 'records', 'lake:catalogue')
            data.put_rows('daily_bars', [
                {'code': 'sh.510300', 'date': day,
                 'amount': 400_000_000 if day == '2026-11-27' else 100_000_000}
                for day in days], keys=('code', 'date'))
            data.bind('daily_src', 'bars', 'lake:daily_bars')
            flow = Radar(data).handle('radar.flow', {'min_amount': 0, 'min_ratio': 2})
            self.assertEqual(flow['state'], 'signal')
            self.assertEqual(flow['as_of'], '2026-11-27')
            self.assertEqual(flow['watermark'], days[-1])  # 11-30, not 11-27
            self.assertGreater(flow['watermark'], flow['as_of'])

    def test_flow_without_data_reports_unavailable_not_clear(self):
        with TemporaryDirectory() as folder, closing(build_data(Path(folder))) as data:
            data.update_registry(lambda _: {'sources': [
                {'id': 'etf_daily', 'storage_id': 'daily_src'},
                {'id': 'etf_catalogue'},
            ], 'radars': []})
            data.put_rows('catalogue', [{'code': 'sh.510300', 'code_name': '沪深300ETF'}],
                          keys=('code',))
            data.bind('etf_catalogue', 'records', 'lake:catalogue')
            flow = Radar(data).handle('radar.flow', {})
            self.assertEqual(flow['state'], 'unavailable')
            self.assertEqual(flow['watermark'], None)
            self.assertEqual(flow['available'], False)
            self.assertEqual(Radar(data).console()[0]['level'], 'warn')

    def test_protocol_routes_radar_without_touching_market_or_collector(self):
        from backend import Modules, Protocol
        import importlib
        ui = importlib.import_module('frontend.ui-protocol')
        class Port:
            def __init__(self): self.calls = []
            def handle(self, operation, data):
                self.calls.append(operation)
                return {'items': []}
        ports = [Port() for _ in range(6)]
        protocol = Protocol(Modules(*ports))
        request = ui.UiRequest('radar-test', 'radar.scan',
                               'urn:lianghua:ui:input:radar.scan:v1', {})
        result = asyncio.run(protocol.send(request))
        self.assertNotEqual(result[0].kind, 'problem')
        self.assertEqual(ports[-1].calls, ['radar.scan'])
        self.assertTrue(all(not port.calls for port in ports[:-1]))


class RadarDailyVerdictTests(unittest.TestCase):
    """One verdict per day, with its evidence and trailing-year position."""

    def test_daily_timeline_marks_signal_day_with_reason_and_percentile(self):
        with TemporaryDirectory() as folder, closing(build_data(Path(folder))) as data:
            days = [f'2026-11-{day:02d}' for day in range(2, 21)]
            codes = ['sh.510300', 'sh.510050', 'sh.510500', 'sh.588000', 'sh.159915']
            data.update_registry(lambda _: {'sources': [
                {'id': 'etf_daily', 'storage_id': 'daily_src'},
                {'id': 'etf_catalogue'},
            ], 'radars': [{'id': 'national_team', 'source': 'etf_daily',
                           'codes': codes, 'min_breadth': 3}]})
            data.put_rows('catalogue', [{'code': code, 'code_name': f'基金{code[-6:]}'}
                                        for code in codes], keys=('code',))
            data.bind('etf_catalogue', 'records', 'lake:catalogue')
            rows = []
            for code in codes:
                for index, day in enumerate(days):
                    amount = 400_000_000 if index == len(days) - 1 else 100_000_000 + index
                    rows.append({'code': code, 'date': day, 'amount': amount})
            data.put_rows('daily_bars', rows, keys=('code', 'date'))
            data.bind('daily_src', 'bars', 'lake:daily_bars')
            verdict = Radar(data).handle('radar.daily', {'min_amount': 0})
            self.assertEqual(verdict['state'], 'signal')
            self.assertEqual(verdict['as_of'], days[-1])
            self.assertEqual(verdict['watermark'], days[-1])
            self.assertTrue(verdict['available'])
            timeline = verdict['days']
            self.assertEqual(timeline[0]['date'], days[-1])
            self.assertEqual(timeline[0]['verdict'], 'signal')
            self.assertEqual(timeline[0]['active_count'], len(codes))
            self.assertIn('同步放量', timeline[0]['reason'])
            self.assertIn('近一年', timeline[0]['reason'])
            self.assertEqual(len(timeline[0]['funds']), len(codes))
            top = timeline[0]['funds'][0]
            self.assertEqual(top['year_pct'], 1.0)  # record day tops its own history
            self.assertEqual(timeline[-1]['verdict'], 'clear')
            self.assertIn('未达', timeline[-1]['reason'])


class RadarVixTests(unittest.TestCase):
    """VIX is FRED context: one fetch, cached, scored without the catalog."""

    @staticmethod
    def _series(high=False):
        from datetime import date, timedelta

        values = [14.0 + (i % 7) * 0.2 for i in range(260)]
        values[-1] = 38.0 if high else 13.5
        start = date(2025, 11, 10)
        return 'observation_date,VIXCLS\n' + ''.join(
            f'{(start + timedelta(days=i)).isoformat()},{value:.2f}\n'
            for i, value in enumerate(values))

    def _radar(self, csv):
        radar = Radar.__new__(Radar)
        radar._vix_cache = None
        calls = []

        def transport(_url):
            calls.append(_url)
            return csv

        return radar, calls, transport

    def test_vix_scores_percentile_and_caches_for_the_day(self):
        from collect.methods import FredSeries

        radar, calls, transport = self._radar(self._series(high=True))
        with patch.object(FredSeries, 'get', staticmethod(transport)):
            first = radar._vix()
            second = radar._vix()
        self.assertEqual(len(calls), 1)  # one public fetch per process day
        self.assertTrue(first['available'])
        self.assertEqual(first['level'], 38.0)
        self.assertEqual(first['regime'], '高波动')
        self.assertEqual(first['state'], 'signal')
        self.assertGreaterEqual(first['pct'], 0.99)
        self.assertLessEqual(len(first['days']), 40)
        self.assertEqual(second, first)

    def test_vix_quiet_day_and_provider_failure(self):
        from collect.methods import FredSeries

        radar, _, transport = self._radar(self._series())
        with patch.object(FredSeries, 'get', staticmethod(transport)):
            quiet = radar._vix()
        self.assertEqual(quiet['regime'], '低波动')
        self.assertEqual(quiet['state'], 'clear')

        broken, _, _ = self._radar('')
        def fail(_url):
            raise OSError('offline')
        with patch.object(FredSeries, 'get', staticmethod(fail)):
            result = broken._vix()
        self.assertEqual(result['state'], 'unavailable')
        self.assertEqual(result['days'], [])

    def test_handle_routes_vix_and_rejects_inputs(self):
        radar = Radar.__new__(Radar)
        with patch.object(radar, '_vix', return_value={'state': 'clear'}) as mocked:
            self.assertEqual(radar.handle('radar.vix', {}), {'state': 'clear'})
            mocked.assert_called_once_with()
        with self.assertRaises(ValueError):
            radar.handle('radar.vix', {'q': 'x'})


class RadarIntradayTests(unittest.TestCase):
    """The session scan caches per day and decides on cross-section breadth."""

    def test_intraday_caches_per_day_and_gates_on_breadth(self):
        from collect import intraday

        calls = []

        class FakeBaostock:
            def __init__(self, config):
                pass

            def collect(self, request):
                calls.append(request['start'])
                records = []
                for code in request['codes']:
                    # First 5 funds burst mid-session, the rest are flat.
                    profile = [1.0] * 48
                    if code in request['codes'][:5]:
                        for i in range(6, 12):
                            profile[i] = 8.0
                    for i, amount in enumerate(profile):
                        records.append({'code': code, 'amount': amount,
                                        'time': f'2026112709{i:02d}000000'})
                return {'records': records, 'raw': []}

        radar = Radar.__new__(Radar)  # no catalog needed for this path
        radar._intraday_cache = {}
        with patch('collect.methods.BaostockDaily', FakeBaostock), \
             patch.object(intraday, 'WATCHLIST', tuple(f'f{i}' for i in range(12))):
            first = radar._intraday(day='2026-11-27')
            self.assertTrue(first['signal'])
            self.assertEqual(first['burst_count'], 5)
            self.assertEqual(first['state'], 'signal')
            # The chart needs the underlying line, not just the burst verdict.
            top = first['items'][0]
            self.assertEqual(len(top['series']), 48)
            self.assertTrue(all('at' in point and 'amount' in point and 'close' in point
                                for point in top['series']))
            self.assertEqual(top['window'][1] - top['window'][0], 3)
            second = radar._intraday(day='2026-11-27')
            self.assertEqual(len(calls), 1)  # cached: no second provider hit

    def test_intraday_rejects_bad_day(self):
        radar = Radar.__new__(Radar)
        radar._intraday_cache = {}
        for bad in ('not-a-date', 12345):
            with self.assertRaises(ValueError):
                radar._intraday(day=bad)

    def test_handle_routes_daily_and_rejects_extra_fields(self):
        radar = Radar.__new__(Radar)
        with patch.object(radar, '_daily', return_value={'days': []}) as mocked:
            self.assertEqual(radar.handle('radar.daily', {'days': 10}), {'days': []})
            mocked.assert_called_once_with(days=10, min_ratio=None,
                                           min_amount=None, min_breadth=None)
        with self.assertRaises(ValueError):
            radar.handle('radar.daily', {'q': 'x'})

    def test_handle_routes_intraday_and_rejects_extra_fields(self):
        radar = Radar.__new__(Radar)
        radar._intraday_cache = {}
        with patch.object(radar, '_intraday', return_value={'ok': True}) as mocked:
            self.assertEqual(radar.handle('radar.intraday', {'day': '2026-11-27'}),
                             {'ok': True})
            mocked.assert_called_once_with(day='2026-11-27', codes=None)
            radar.handle('radar.intraday', {'day': '2026-11-27', 'codes': ['f0']})
            mocked.assert_called_with(day='2026-11-27', codes=['f0'])
        with self.assertRaises(ValueError):
            radar.handle('radar.intraday', {'q': 'x'})
