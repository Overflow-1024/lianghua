"""Market collection commands use the registered market and existing collector."""
import contextlib
import asyncio
import importlib
import io
import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

from collect.core import Collect
from collect.methods import Methods
from collect.sources import Sources
from market import DataBus
from protocol import DataError, TableQuery
from backend import Modules, Protocol
from storage import DataStore
from frontend import cli

ui = importlib.import_module('frontend.ui-protocol')


def save_daily_fixture(bus, sessions, rows, *, types=None):
    bus.put_rows('fixture_bars', rows, keys=('code', 'date'), updates=(), storage='parquet', types=types)
    reference = 'lake:fixture_bars'
    bus.bind('fixture', 'bars', reference)
    bus.save_calendar('fixture', {'sessions': sessions,
        'coverage': [{'start': sessions[0], 'end': sessions[-1]}]})
    bus.save_manifest('fixture', {'schema': 3, 'fields': {}, 'calendar': 'calendar.json',
        'scope': {'symbols': sorted({row['code'] for row in rows}), 'universe': 'market'},
        'inputs': {'bars': reference}})


def bridge(backend):
    def send(request):
        if request.operation == 'service.info':
            return [ui.UiMessage('service', 'resource', 'urn:service',
                'urn:lianghua:ui:output:service.info:v1', {'root': str(Path.cwd())},
                correlation_id=request.request_id)]
        return asyncio.run(backend.send(request))
    return send


class CollectionCommandTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.bus = DataBus(DataStore(Path(self.temp.name)))
        self.sources = Sources(self.bus)
        self.sources.register({'id': 'prices', 'name': 'Prices', 'method': 'fixture',
                               'data_type': 'prices', 'frequency': 'daily',
                               'defaults': {}, 'params': {'key_fields': ['code', 'date']}})
        self.bus.update_registry(lambda r: {**r, 'markets': [{
            'scope': 'TEST', 'name': '测试市场', 'timezone': 'Asia/Shanghai',
            'collect': {'default': ['prices'], 'codes': ['X', 'Y'],
                        'data': {'prices': {'source': 'prices'}}}}]})
        self.calls = []
        def fetch(source, request):
            self.calls.append(request)
            return {'records': [{'code': code, 'date': request['end'], 'close': 10.}
                                for code in request['codes']], 'raw': [],
                    'scope': {'end': request['end']}}
        self.collect = Collect(self.sources, Methods(self.bus, {'fixture': fetch}))
        self.addCleanup(self.collect.close)

    def test_source_run_keeps_good_securities_when_another_fails(self):
        def fetch(source, request):
            self.calls.append(request)
            if request['codes'] == ['Y']:
                raise ValueError('connection closed')
            return {'records': [{'code': code, 'date': request['end'], 'close': 10.}
                                for code in request['codes']],
                    'raw': [{'codes': request['codes']}], 'scope': {}}
        self.collect.methods.handlers['fixture'] = fetch
        with patch.object(self.collect.methods, 'coverage', side_effect=AssertionError('ordinary collection must not inspect coverage')):
            result = self.collect.run({'source_id': 'prices', 'codes': ['X', 'Y', 'Z'],
                                       'start': '2026-10-01', 'end': '2026-10-14'})
        self.assertEqual(result['outcome'], 'partial')
        self.assertEqual(result['records'], 2)
        self.assertEqual([item['code'] for item in result['failures']], ['Y'])
        rows = self.collect.methods.records(self.sources.get('prices'))['records']
        self.assertEqual([row['code'] for row in rows], ['X', 'Z'])

    def test_market_request_plans_in_collector_without_interaction_core(self):
        result = self.collect.run({'market': 'TEST', 'command': 'range',
                                   'start': '2026-10-01', 'end': '2026-10-14'})
        self.assertEqual(result['outcome'], 'succeeded')
        self.assertEqual(result['market'], 'TEST')
        self.assertEqual([request['codes'] for request in self.calls], [['X'], ['Y']])

    def test_binding_codes_need_no_stock_catalogue_or_market_codes(self):
        self.bus.update_registry(lambda r: {**r, 'markets': [{'scope': 'OTHER',
            'timezone': 'UTC', 'collect': {'default': ['series'],
            'data': {'series': {'source': 'prices', 'codes': ['INDEX']}}}}]})
        result = self.collect.run({'market': 'OTHER', 'command': 'range',
                                   'start': '2026-10-01', 'end': '2026-10-14'})
        self.assertEqual(result['outcome'], 'succeeded')
        self.assertEqual([request['codes'] for request in self.calls], [['INDEX']])

    def test_market_latest_uses_each_security_watermark(self):
        self.collect.run({'source_id': 'prices', 'codes': ['X'],
                          'start': '2026-10-01', 'end': '2026-10-14'})
        self.collect.run({'source_id': 'prices', 'codes': ['Y'],
                          'start': '2026-10-01', 'end': '2026-10-20'})
        self.calls.clear()
        result = self.collect.run({'market': 'TEST', 'command': 'latest'})
        self.assertEqual(result['outcome'], 'succeeded')
        self.assertEqual({request['codes'][0]: request['start'] for request in self.calls},
                         {'X': '2026-10-14', 'Y': '2026-10-20'})

    def test_market_latest_without_history_keeps_other_securities(self):
        self.collect.run({'source_id': 'prices', 'codes': ['X'],
                          'start': '2026-10-01', 'end': '2026-10-14'})
        self.calls.clear()
        result = self.collect.run({'market': 'TEST', 'command': 'latest'})
        self.assertEqual(result['outcome'], 'partial')
        self.assertEqual([item['code'] for item in result['failures']], ['Y'])
        self.assertEqual([request['codes'] for request in self.calls], [['X']])

    def test_latest_collects_new_securities_from_catalogue_listing_dates(self):
        self.sources.register({'id': 'catalogue', 'name': 'Catalogue',
            'method': 'catalogue_fixture', 'data_type': 'catalogue',
            'frequency': 'snapshot', 'defaults': {}, 'params': {'key_fields': ['code']}})
        self.collect.methods.handlers['catalogue_fixture'] = lambda source, request: {
            'records': [{'code': 'X', 'listed': '2020-01-02'},
                        {'code': 'Y', 'listed': '2026-10-22'}], 'raw': [], 'scope': {}}
        def register(registry):
            registry['markets'][0]['collect'].pop('codes')
            registry['markets'][0]['collect']['securities'] = {
                'source': 'catalogue', 'code': 'code', 'from': 'listed', 'to': 'delisted'}
            return registry
        self.bus.update_registry(register)
        self.collect.run({'source_id': 'prices', 'codes': ['X'],
                          'start': '2026-10-01', 'end': '2026-10-14'})
        self.calls.clear()
        result = self.collect.run({'market': 'TEST', 'command': 'latest'})
        self.assertEqual(result['outcome'], 'succeeded')
        self.assertEqual({r['codes'][0]: r['start'] for r in self.calls},
                         {'X': '2026-10-14', 'Y': '2026-10-22'})
        self.calls.clear()
        result = self.collect.run({'market': 'TEST', 'command': 'latest', 'codes': ['Y']})
        self.assertEqual(result['outcome'], 'succeeded')
        self.assertEqual([r['codes'] for r in self.calls], [['Y']])

    def test_prices_use_only_catalogue_securities_listed_in_the_interval(self):
        from collect.methods import Catalogue
        self.sources.register({'id': 'catalogue', 'name': 'Catalogue', 'method': 'catalogue',
                               'data_type': 'catalogue', 'frequency': 'snapshot', 'defaults': {}})
        def register(registry):
            registry['markets'][0]['collect'] = {'default': ['prices'],
                'securities': {'source': 'catalogue', 'code': 'code', 'from': 'ipoDate',
                               'to': 'outDate', 'exchanges': ['sh', 'sz']},
                'data': {'prices': {'source': 'prices'}}}
            return registry
        self.bus.update_registry(register)
        rows = [dict(code='sh.600003', ipoDate='2019-07-01', outDate='', type='1', status='1'),
                dict(code='sz.000004', ipoDate='2020-03-02', outDate='', type='1', status='1')]
        with patch.object(Catalogue, 'collect', return_value={'records': rows, 'raw': [], 'scope': {}}):
            result = self.collect.run({'market': 'TEST', 'command': 'range',
                                       'start': '2020-02-03', 'end': '2020-02-04'})
        self.assertEqual(result['outcome'], 'succeeded')
        self.assertEqual([r['codes'] for r in self.calls], [['sh.600003']])
        self.assertEqual([r['code'] for r in self.collect.methods.records(self.sources.get('prices'))['records']],
                         ['sh.600003'])

    def test_explicit_latest_with_history_does_not_require_catalogue(self):
        self.sources.register({'id': 'catalogue', 'name': 'Catalogue',
            'method': 'catalogue_fixture', 'frequency': 'snapshot', 'defaults': {}})
        def fail(source, request):
            raise ValueError('catalogue offline')
        self.collect.methods.handlers['catalogue_fixture'] = fail
        def register(registry):
            registry['markets'][0]['collect']['securities'] = {
                'source': 'catalogue', 'code': 'code', 'from': 'listed', 'to': 'delisted'}
            return registry
        self.bus.update_registry(register)
        self.collect.run({'source_id': 'prices', 'codes': ['X'],
                          'start': '2026-10-01', 'end': '2026-10-14'})
        self.calls.clear()
        result = self.collect.run({'market': 'TEST', 'command': 'latest', 'codes': ['X']})
        self.assertEqual(result['outcome'], 'succeeded')
        self.assertEqual([(r['codes'], r['start']) for r in self.calls], [(['X'], '2026-10-14')])

    def test_shared_storage_sources_keep_their_original_request_start(self):
        save_daily_fixture(self.bus, ['2020-02-04', '2020-02-05', '2020-02-06', '2020-02-07'],
                           [{'code': 'sh.600003', 'date': '2020-02-04', 'close': 11.}])
        identities = ('first_daily', 'second_daily')
        for identity in identities:
            self.sources.register({'id': identity, 'name': identity, 'method': 'fixture',
                'data_type': 'daily', 'frequency': 'daily', 'defaults': {}, 'fields': ['close'],
                'dataset_id': 'fixture', 'storage_id': 'fixture'})
        def register(registry):
            registry['markets'][0]['collect'] = {'default': list(identities),
                'codes': ['sh.600003'], 'data': {name: {'source': name} for name in identities}}
            return registry
        self.bus.update_registry(register)
        calls = []
        def fetch(source, request):
            calls.append((source['id'], request['start']))
            return {'records': [{'code': 'sh.600003', 'date': day, 'close': 12.}
                for day in ('2020-02-05', '2020-02-06') if request['start'] <= day <= request['end']],
                'raw': [], 'scope': {}}
        self.collect.methods.handlers['fixture'] = fetch
        result = self.collect.run({'market': 'TEST', 'command': 'latest', 'end': '2020-02-06'})
        self.assertEqual(result['outcome'], 'succeeded')
        rows = self.bus.table(self.bus.source('fixture', 'bars')).to_pylist()
        self.assertEqual({row['date']: row['close'] for row in rows},
                         {'2020-02-04': 11., '2020-02-05': 12., '2020-02-06': 12.})
        self.assertEqual(calls, [(identity, '2020-02-05') for identity in identities])

    def test_security_results_share_one_publication_with_correct_evidence_offsets(self):
        def fetch(source, request):
            return {'records': [{'code': request['codes'][0], 'date': request['end'],
                                 'close': 10., 'raw_page': 0}],
                    'raw': [{'code': request['codes'][0]}], 'scope': {}}
        self.collect.methods.handlers['fixture'] = fetch
        with patch.object(self.collect.methods, 'publish', wraps=self.collect.methods.publish) as publish:
            result = self.collect.run({'source_id': 'prices', 'codes': ['X', 'Y'],
                                       'start': '2026-10-01', 'end': '2026-10-14'})
        self.assertEqual(result['outcome'], 'succeeded')
        self.assertEqual(publish.call_count, 1)
        source = self.sources.get('prices')
        rows = self.collect.methods.records(source)['records']
        self.assertEqual([self.collect.methods.record_evidence(row) for row in rows],
                         [[{'code': 'X'}], [{'code': 'Y'}]])

    def test_source_lock_stays_held_across_publication_batches(self):
        attempted = []
        def fetch(source, request):
            attempted.append(request['codes'][0])
            with self.assertRaisesRegex(RuntimeError, 'already running'):
                self.collect.run({'source_id': 'prices', 'codes': ['Z'],
                                  'start': request['start'], 'end': request['end']})
            return {'records': [{'code': request['codes'][0], 'date': request['end'], 'close': 10.}],
                    'raw': [], 'scope': {}}
        self.collect.methods.handlers['fixture'] = fetch
        self.bus.update_registry(lambda r: {**r, 'markets': [{**r['markets'][0],
            'collect': {**r['markets'][0]['collect'], 'batch_size': 1}}]})
        result = self.collect.run({'market': 'TEST', 'command': 'range',
                                   'start': '2026-10-01', 'end': '2026-10-14'})
        self.assertEqual(result['outcome'], 'succeeded')
        self.assertEqual(attempted, ['X', 'Y'])

    def test_partial_and_empty_results_are_received_not_full_table_counts(self):
        self.collect.run({'source_id': 'prices', 'codes': ['OLD'],
                          'start': '2026-10-01', 'end': '2026-10-14'})
        def fetch(source, request):
            return {'records': [] if request['codes'] == ['Y'] else [
                {'code': request['codes'][0], 'date': request['end'], 'close': 10.}],
                'raw': [{'code': request['codes'][0]}], 'scope': {}}
        self.collect.methods.handlers['fixture'] = fetch
        result = self.collect.run({'source_id': 'prices', 'codes': ['X', 'Y'],
                                   'start': '2026-10-01', 'end': '2026-10-14'})
        self.assertEqual(result['outcome'], 'succeeded')
        self.assertEqual(result['records'], 1)
        self.assertEqual(result['empty_codes'], ['Y'])
        rows = self.collect.methods.records(self.sources.get('prices'))['records']
        self.assertEqual([row['code'] for row in rows], ['OLD', 'X'])

    def test_daily_overlap_keeps_stored_bar_and_publishes_other_securities_together(self):
        save_daily_fixture(self.bus, ['2026-10-01', '2026-10-02'],
                           [{'code': 'sh.600000', 'date': '2026-10-01', 'close': 10.}])
        self.sources.register({'id': 'daily', 'name': 'Daily', 'method': 'daily_fixture',
            'data_type': 'daily', 'frequency': 'daily', 'dataset_id': 'fixture',
            'storage_id': 'fixture', 'calendar': 'calendar.json', 'fields': ['close'], 'defaults': {}})
        self.collect.methods.handlers['daily_fixture'] = lambda source, request: {
            'records': [{'code': request['codes'][0], 'date': request['end'], 'close': 11.}],
            'raw': [{'code': request['codes'][0]}], 'scope': {}}
        with patch.object(self.collect.methods, 'publish', wraps=self.collect.methods.publish) as publish:
            result = self.collect.run({'source_id': 'daily', 'codes': ['sh.600000', 'sh.600001', 'sh.600002'],
                                       'start': '2026-10-01', 'end': '2026-10-01'})
        self.assertEqual(result['outcome'], 'succeeded')
        self.assertEqual(result['records'], 3)
        self.assertEqual(result['failures'], [])
        self.assertEqual(publish.call_count, 1)
        reference = self.bus.source('fixture', 'bars')
        rows = self.bus.table(reference, order=('code', 'date')).to_pylist()
        self.assertEqual({row['code']: row['close'] for row in rows},
                         {'sh.600000': 10., 'sh.600001': 11., 'sh.600002': 11.})
        self.collect._fetch_only({'source_id': 'daily', 'codes': ['sh.600000'],
                                  'start': '2026-10-01', 'end': '2026-10-01'})
        self.collect._fetch_thread.join(2)
        job_id = self.collect._current_job_id
        self.assertEqual(self.collect.status(job_id)['status'], 'awaiting_publish')
        self.collect._merge_task(job_id, False)
        self.assertEqual(self.collect.status(job_id)['outcome'], 'succeeded')
        self.assertEqual(self.bus.table(reference, order=('code', 'date')).to_pylist(), rows)

    def invoke(self, selector, **values):
        from backend import CollectionPort
        class Port:
            def handle(self, operation, data): return {}
        port = Port()
        adapter = CollectionPort(self.collect)
        backend = Protocol(Modules(port, port, adapter, self.collect, port))
        backend.close = lambda: None
        seen = []
        original = backend.send
        async def send(request):
            seen.append(request)
            return await original(request)
        backend.send = send
        action = ui.UiAction('test', 'invoke', 'cli', {'selector': selector, **values}, 'cli.collect')
        with patch.object(ui, '_send_backend', side_effect=bridge(backend)):
            state = ui.exchange(action)
        self.assertNotIn('cli.collect', [request.operation for request in seen])
        self.assertTrue(all('selector' not in request.data for request in seen))
        slot = state.targets['cli']
        if slot.problems:
            raise ValueError(slot.problems[0].title)
        return slot.messages[0].data

    def test_year_range_is_resolved_only_in_the_interaction_core(self):
        result=self.invoke('测试市场:[2003,2012]')
        self.assertEqual(result['outcome'],'succeeded')
        self.assertEqual(self.calls[0]['start'],'2003-01-01')
        self.assertEqual(self.calls[0]['end'],'2012-12-31')

    def test_market_range_batches_inside_collection(self):
        def change(registry):
            registry['markets'][0]['collect']['batch_size']=1
            return registry
        self.bus.update_registry(change)
        result=self.invoke('测试市场:[2003,2012]')
        self.assertEqual(result['outcome'],'succeeded')
        self.assertEqual([r['codes'] for r in self.calls],[['X'],['Y']])

    def test_invalid_or_ambiguous_range_fetches_nothing(self):
        for selector,values in [('TEST:[2012,2003]',{}),('TEST:[2003,2012]',{'start':'2004-01-01','end':'2004-12-31'}),
                                ('TEST:[2003-02-30,2012-12-31]',{})]:
            with self.assertRaises(ValueError):self.invoke(selector,**values)
        self.assertEqual(self.calls,[])

    def test_range_resolves_market_and_uses_full_registered_codes(self):
        result = self.invoke('测试市场:range', start='2026-10-01', end='2026-10-14')
        self.assertEqual(result['outcome'], 'succeeded')
        self.assertEqual([request['codes'] for request in self.calls], [['X'], ['Y']])
        self.assertEqual(self.calls[0]['start'], '2026-10-01')

    def test_catalogue_uses_the_shared_market_code_rule(self):
        self.sources.register({'id': 'catalogue', 'name': 'Catalogue',
                               'method': 'catalogue_fixture', 'data_type': 'catalogue',
                               'frequency': 'snapshot', 'defaults': {},
                               'params': {'key_fields': ['code']}})
        self.collect.methods.handlers['catalogue_fixture'] = lambda source, request: {
            'records': [{'code': 'X'}, {'code': 'Y'}], 'raw': [], 'scope': {}}
        def change(registry):
            market = registry['markets'][0]
            market['code_pattern'] = 'X'
            market['collect'].pop('codes')
            market['collect']['securities'] = {
                'source': 'catalogue', 'code': 'code', 'from': 'listed', 'to': 'delisted'}
            return registry
        self.bus.update_registry(change)
        self.invoke('TEST:range', start='2026-10-01', end='2026-10-14')
        self.assertEqual(self.calls[-1]['codes'], ['X'])

    def test_latest_includes_last_stored_day_and_today(self):
        self.invoke('TEST:range', start='2026-10-01', end='2026-10-14')
        self.invoke('TEST:latest')
        self.assertEqual(self.calls[-1]['start'], '2026-10-14')
        self.assertEqual(self.calls[-1]['end'], datetime.now().astimezone(
            __import__('zoneinfo').ZoneInfo('Asia/Shanghai')).date().isoformat())
        self.assertNotIn('force', self.calls[-1])
        self.assertNotIn('refresh', self.calls[-1])

    def test_explicit_refresh_reaches_existing_collection_port(self):
        args=cli.build_parser().parse_args(['--collect','TEST:[2014,2015]','--refresh'])
        self.assertTrue(cli.to_action(args).data['refresh'])
        self.invoke('TEST:[2014,2015]',refresh=True)
        self.assertNotIn('force', self.calls[-1])
        self.assertTrue(self.calls[-1]['refresh'])

    def test_empty_latest_invalid_market_and_bad_parameters_never_fetch(self):
        for selector, values in [('TEST:latest',{}),('OTHER:latest',{}),('TEST:other',{}),('TEST:doctor',{}),
            ('TEST:range',{}),('TEST:latest',{'start':'2026-10-01'}),
            ('TEST:range',{'data':'missing','start':'2026-10-01','end':'2026-10-14'})]:
            with self.assertRaises(ValueError): self.invoke(selector,**values)
        self.assertEqual(self.calls,[])

    def test_failed_provider_fails_the_interaction(self):
        def fail(source,request):raise ValueError('provider failed')
        self.collect.methods.handlers['fixture']=fail
        with self.assertRaises(ValueError):
            self.invoke('TEST:range',start='2026-10-01',end='2026-10-14')

    def test_check_reports_incomplete_without_fetching(self):
        self.collect.run({'source_id': 'prices', 'codes': ['X', 'Y'],
                          'start': '2026-10-01', 'end': '2026-10-14'})
        self.calls.clear()
        with patch.object(self.collect.methods,'coverage',return_value={'complete':False,'fields':('close',)}):
            result=self.invoke('TEST:check',start='2026-10-01',end='2026-10-14')
        self.assertEqual(result['status'],'incomplete')
        self.assertEqual(result['plans'][0]['coverage']['fields'],['close'])
        self.assertEqual(self.calls,[])

    def test_retired_frontend_auto_loop_is_rejected(self):
        with self.assertRaises(ValueError):
            self.invoke('TEST:auto')
        self.assertEqual(self.calls, [])

    def test_today_request_queries_calendar_beyond_end(self):
        from collect.methods import BaostockDaily
        from types import SimpleNamespace
        from datetime import timedelta
        today = datetime.now().date()
        observed = []
        class Provider:
            def login(self): return SimpleNamespace(error_code='0')
            def logout(self): pass
            def query_history_k_data_plus(self, code, fields, **kwargs):
                return SimpleNamespace(error_code='0', fields=fields.split(','), next=lambda: False)
        def calendar(provider, start, end, *, call=None, must_cover=None):
            observed.append(end)
            return [today, today+timedelta(days=1)], {}
        import sys
        with patch.dict(sys.modules, {'baostock': Provider()}), patch.object(BaostockDaily, 'trade_calendar', side_effect=calendar):
            BaostockDaily({}).collect({'codes':['sh.600036'],'start':today.isoformat(),'end':today.isoformat()})
        self.assertGreater(observed[0], today.isoformat())

    def test_refresh_updates_overlapping_day_but_default_rejects_conflict(self):
        from collect.methods import Methods
        old = {'close':10., 'amount':20.}
        new = {'close':11., 'amount':None}
        with self.assertRaises(DataError):
            Methods._merge_daily_row(old, new, ('X','2026-10-14'))
        self.assertEqual(Methods._merge_daily_row(old, new, ('X','2026-10-14'), refresh=True),
                         {'close':11.,'amount':20.})

    def test_catalogue_is_an_existing_method_packet_not_private_storage(self):
        from collect import methods
        from types import SimpleNamespace
        response = SimpleNamespace(raise_for_status=lambda:None, json=lambda:{
            'result':[{'A_STOCK_CODE':'600036','COMPANY_ABBR':'Example',
                       'LIST_DATE':'20020409','DELIST_DATE':'-'}], 'pageHelp':{'total':1}})
        retired = SimpleNamespace(raise_for_status=lambda:None, json=lambda:{
            'result':[{'A_STOCK_CODE':'600005','COMPANY_ABBR':'Retired',
                       'LIST_DATE':'19990803','DELIST_DATE':'20170214'}], 'pageHelp':{'total':1}})
        self.assertIn('catalogue', methods.DEFAULT_METHODS)
        with patch('requests.get', side_effect=[response,retired]), patch.object(methods.BseCatalogue, 'collect') as bse:
            packet = methods.DEFAULT_METHODS['catalogue']({}).collect({'exchanges':['sh']})
        bse.assert_not_called()
        self.assertEqual([r['code'] for r in packet['records']], ['sh.600036','sh.600005'])
        self.assertEqual(len(packet['raw']), 2)
        self.assertEqual(packet['records'][1]['outDate'], '2017-02-14')
        response.json = lambda:{'result':[], 'pageHelp':{'total':2}}
        with patch('requests.get', return_value=response), self.assertRaises(methods.CollectionError):
            methods.Catalogue({}).collect({'exchanges':['sh']})



class CollectCliTests(unittest.TestCase):
    def test_cli_only_passes_arguments_to_interaction_core(self):
        args=cli.build_parser().parse_args(['--collect','TEST:range','--start','2014-01-01','--end','2026-10-14'])
        action=cli.to_action(args)
        self.assertEqual(action.operation,'cli.collect')
        self.assertEqual(action.data['selector'],'TEST:range')
        self.assertNotIn('config',action.data)

    def test_backend_has_no_cli_collection_command(self):
        from backend import export_operations
        self.assertNotIn('cli.collect',export_operations())
        self.assertFalse((Path(__file__).parents[1]/'src/collect/command.py').exists())

class BseSourceTests(unittest.TestCase):
    def page(self, number, total=2):
        return {'number':number,'totalPages':2,'totalElements':total,'numberOfElements':1,
                'content':[{'xxzqdm':f'92000{number}','xxzqjc':'公司','fxssrq':'20240102'}]}

    def test_catalogue_reads_every_page_and_keeps_raw_pages(self):
        from collect.methods import BseCatalogue
        seen=[]
        def page(number):seen.append(number);return self.page(number)
        packet=BseCatalogue({},transport=page).collect({})
        self.assertEqual(seen,[0,1])
        self.assertEqual([r['code'] for r in packet['records']],['bj.920000','bj.920001'])
        self.assertEqual(packet['records'][1]['raw_page'],1)
        self.assertEqual(packet['records'][0]['ipoDate'],'2024-01-02')
        self.assertEqual(len(packet['raw']),2)

    def test_catalogue_rejects_changed_total_and_duplicate_codes(self):
        from collect.methods import BseCatalogue,CollectionError
        for page in [lambda n:self.page(n,2+n), lambda n:self.page(0)]:
            with self.assertRaises(CollectionError):BseCatalogue({},transport=page).collect({})

    def test_bse_daily_converts_lots_to_shares_and_preserves_evidence(self):
        from collect.methods import EastmoneyDaily
        response={'rc':0,'data':{'code':'920000','klines':[
            '2026-10-16,10,11,12,9,23,24000,30,10,1,2']}}
        seen=[]
        def get(url):seen.append(url);return response
        packet=EastmoneyDaily({},transport=get).collect({'codes':['bj.920000'],
            'start':'2026-10-16','end':'2026-10-16',
            'fields':['open','high','low','close','volume','amount','pctChg','turn']})
        self.assertEqual(packet['records'][0]['volume'],2300)
        self.assertEqual(packet['records'][0]['amount'],24000)
        self.assertEqual(packet['records'][0]['code'],'bj.920000')
        self.assertEqual(packet['raw'][0]['response'],response)
        self.assertIn('secid=0.920000',seen[0])

    def test_daily_rejects_unknown_fields_bad_rows_and_wrong_identity(self):
        from collect.methods import EastmoneyDaily,CollectionError
        request={'codes':['bj.920000'],'start':'2026-10-16','end':'2026-10-16','fields':['unknown']}
        with self.assertRaises(ValueError):EastmoneyDaily({}).collect(request)
        request['fields']=['close']
        for data in [{'code':'920001','klines':['2026-10-16,10,11,12,9,23,24000,30,10,1,2']},
                     {'code':'920000','klines':['2026-10-16,10,nan,12,9,23,24000,30,10,1,2']}]:
            with self.assertRaises(CollectionError):
                EastmoneyDaily({},transport=lambda url:{'rc':0,'data':data}).collect(request)

    def test_daily_dispatches_provider_and_offsets_raw_pages(self):
        from collect.methods import BaostockDaily, EastmoneyDaily
        from datetime import date
        from types import SimpleNamespace
        import sys
        provider=SimpleNamespace(login=lambda:SimpleNamespace(error_code='0'),logout=lambda:None,
            query_history_k_data_plus=lambda *args,**kwargs:SimpleNamespace(error_code='0',fields=args[1].split(','),next=lambda:False))
        packet={'records':[{'code':'bj.920000','date':'2026-10-16','close':11.,'raw_page':0}],
                'raw':[{'provider':'eastmoney'}]}
        with patch.dict(sys.modules,{'baostock':provider}), \
                patch.object(BaostockDaily,'trade_calendar',return_value=([date(2026,10,16),date(2026,10,19)],{})), \
                patch.object(EastmoneyDaily,'collect',return_value=packet) as fetch:
            result=BaostockDaily({}).collect({'codes':['sh.600000','bj.920000'],
                'fields':['close'],'start':'2026-10-16','end':'2026-10-16'})
        self.assertEqual(fetch.call_args.args[0]['codes'],['bj.920000'])
        self.assertEqual(result['records'][0]['raw_page'],2)
        self.assertEqual(result['raw'][2]['provider'],'eastmoney')

    def test_bse_transport_accepts_jsonp_and_uses_post_redirect_support(self):
        from collect.methods import BseCatalogue
        from types import SimpleNamespace
        body='null('+json.dumps([self.page(0)])+')'
        response=SimpleNamespace(text=body,raise_for_status=lambda:None)
        with patch('requests.post',return_value=response) as post:
            page=BseCatalogue.page(0)
        self.assertEqual(page['totalElements'],2)
        self.assertEqual(post.call_args.kwargs['data']['page'],'0')
        self.assertEqual(post.call_args.kwargs['timeout'],30)

class EastmoneyFactorTests(unittest.TestCase):
    def request(self):
        return {'codes':['bj.920000'],'start':'2026-10-16','end':'2026-10-16',
                'fields':['peTTM','pbMRQ','psTTM','pcfNcfTTM']}

    def values(self):
        return [{'SECUCODE':'920000.BJ','SECURITY_CODE':'920000','TRADE_DATE':'2026-10-16 00:00:00',
                 'PE_TTM':20.,'PB_MRQ':2.,'PS_TTM':3.,'PCF_OCF_TTM':999.,'TOTAL_MARKET_CAP':1200.}]

    def cash(self):
        return [{'SECUCODE':'920000.BJ','SECURITY_CODE':'920000','REPORT_DATE':report,
                 'NOTICE_DATE':notice,'CCE_ADD':value} for report,notice,value in [
                     ('2026-06-30','2026-08-14',60.),('2025-12-31','2026-04-21',100.),
                     ('2025-06-30','2025-08-14',40.),('2026-09-30','2026-10-30',9000.)]]

    def transport(self, url):
        from urllib.parse import urlparse,parse_qs
        query=parse_qs(urlparse(url).query)
        rows=self.cash() if query['reportName']==['RPT_DMSK_FN_CASHFLOW'] else self.values()
        return {'success':True,'code':0,'result':{'pages':1,'count':len(rows),'data':rows}}

    def test_exact_cash_definition_and_no_future_reports(self):
        from collect.methods import EastmoneyFactors
        packet=EastmoneyFactors({},transport=self.transport).collect(self.request())
        row=packet['records'][0]
        self.assertEqual(row['pcfNcfTTM'],10.) # 1200 / (60 + 100 - 40)
        self.assertNotEqual(row['pcfNcfTTM'],999.)
        self.assertEqual(row['peTTM'],20.)
        self.assertEqual(len(packet['raw']),2)
        self.assertEqual(row['date'],'2026-10-16')

    def test_missing_prior_year_or_undisclosed_cash_is_not_backfilled(self):
        from collect.methods import EastmoneyFactors,CollectionError
        for rows in [self.cash()[:2], [{**r,'NOTICE_DATE':'2026-10-30'} for r in self.cash()]]:
            with patch.object(self,'cash',return_value=rows):
                with self.assertRaises(CollectionError):
                    EastmoneyFactors({},transport=self.transport).collect(self.request())

    def test_wrong_identity_duplicate_dates_and_bad_numbers_reject_whole_packet(self):
        from collect.methods import EastmoneyFactors,CollectionError
        for rows in [[{**self.values()[0],'SECUCODE':'920000.SZ'}],self.values()*2,
                     [{**self.values()[0],'PE_TTM':float('nan')}]]:
            with patch.object(self,'values',return_value=rows):
                with self.assertRaises(CollectionError):
                    EastmoneyFactors({},transport=self.transport).collect(self.request())

    def test_daily_merges_standard_factors_with_prices(self):
        from collect.methods import EastmoneyDaily
        def fetch(url):
            if 'kline/get' in url:return {'rc':0,'data':{'code':'920000','klines':[
                '2026-10-16,10,11,12,9,23,24000,30,10,1,2']}}
            return self.transport(url)
        packet=EastmoneyDaily({},transport=fetch).collect({**self.request(),
            'fields':['open','high','low','close','volume','amount','peTTM','pbMRQ','psTTM','pcfNcfTTM']})
        self.assertEqual(packet['records'][0]['pcfNcfTTM'],10.)
        self.assertEqual(packet['records'][0]['volume'],2300.)
        self.assertEqual({p['provider'] for p in packet['raw']},{'eastmoney'})

    def test_daily_trading_status_requires_actual_trades(self):
        from collect.methods import EastmoneyDaily,CollectionError
        request={'codes':['bj.920000'],'start':'2026-10-16','end':'2026-10-16','fields':['close','tradestatus']}
        response={'rc':0,'data':{'code':'920000','klines':['2026-10-16,10,11,12,9,23,24000,30,10,1,2']}}
        packet=EastmoneyDaily({},transport=lambda url:response).collect(request)
        self.assertEqual(packet['records'][0]['tradestatus'],1.)
        response['data']['klines']=['2026-10-16,10,11,12,9,0,0,30,10,1,0']
        with self.assertRaises(CollectionError):EastmoneyDaily({},transport=lambda url:response).collect(request)

    def test_missing_factor_date_is_not_silently_skipped(self):
        from collect.methods import EastmoneyDaily,CollectionError
        def fetch(url):
            if 'kline/get' in url:return {'rc':0,'data':{'code':'920000','klines':[
                '2026-10-15,10,11,12,9,23,24000,30,10,1,2']}}
            return self.transport(url)
        with self.assertRaises(CollectionError):
            EastmoneyDaily({},transport=fetch).collect({**self.request(),'start':'2026-10-15',
                'fields':['close','peTTM']})

class HistoricalFillTests(unittest.TestCase):
    def test_partial_calendar_cannot_shorten_requested_history(self):
        from collect.methods import Methods
        request={'codes':['sh.600000'],'start':'2003-01-01','end':'2026-10-17'}
        coverage={'calendar_complete':False,'missing':{'sh.600000':['2014-01-02']}}
        self.assertEqual(Methods.missing_request(request,coverage),request)


    def test_old_and_new_years_read_with_different_optional_columns(self):
        with tempfile.TemporaryDirectory() as folder:
            with contextlib.closing(DataBus(DataStore(Path(folder)))) as bus:
                row = {'code': 'sh.600000', 'date': '2003-12-31', 'close': 10.}
                save_daily_fixture(bus, ['2003-12-31', '2004-01-02', '2004-01-05'],
                                   [{**row, 'name': '浦发银行'}], types={'peTTM': 'DOUBLE'})
                bus.put_rows('fixture_bars', [{**row, 'date': '2004-01-02', 'peTTM': 10.}],
                             keys=('code', 'date'))
                page = Methods(bus).daily_collection_page({'id': 'fixture'}, 'fixture')
            self.assertEqual(page['total'],2)
            self.assertEqual(page['records'][0]['name'], '浦发银行')
            self.assertIsNone(page['records'][0]['peTTM'])
            self.assertIsNone(page['records'][1]['name'])
            self.assertEqual(page['records'][1]['peTTM'],10.)

class HaltSourceTests(unittest.TestCase):
    def fetch(self, status):
        from collect.methods import BaostockDaily
        from types import SimpleNamespace
        from datetime import date
        import sys
        values={'date':'2009-12-29','code':'sh.600001','open':'10','high':'10','low':'10','close':'10',
                'volume':'','amount':'','tradestatus':status}
        def query(code, fields, **kwargs):
            names=fields.split(',');row=[values[n] for n in names]
            return SimpleNamespace(error_code='0',fields=names,next=iter([True,False]).__next__,get_row_data=lambda:row)
        provider=SimpleNamespace(login=lambda:SimpleNamespace(error_code='0'),logout=lambda:None,
                                 query_history_k_data_plus=query)
        with patch.dict(sys.modules,{'baostock':provider}),patch.object(BaostockDaily,'trade_calendar',
                return_value=([date(2009,12,29),date(2009,12,30)],{})):
            return BaostockDaily({}).collect({'codes':['sh.600001'],'start':'2009-12-29','end':'2009-12-29',
                'fields':['open','high','low','close','volume','amount','tradestatus']})

    def test_explicit_halt_has_zero_traded_quantity_without_changing_raw(self):
        packet=self.fetch('0')
        self.assertEqual(packet['records'][0]['volume'],0.)
        self.assertEqual(packet['records'][0]['amount'],0.)
        self.assertEqual(packet['raw'][1]['response']['rows'][0][-3:-1],['',''])

    def test_unknown_traded_quantity_is_not_filled_on_a_trading_day(self):
        from collect.methods import CollectionError
        with self.assertRaises(CollectionError):self.fetch('1')

class BridgeBatchTests(unittest.TestCase):
    def test_progress_and_next_request_in_one_pipe_write_are_both_consumed(self):
        import subprocess,sys,selectors
        from dataclasses import asdict
        from types import SimpleNamespace
        pending=ui.UiState(targets={'cli':ui.UiSlot(operations={'cli.collect':ui.UiOperationState(status='pending')})})
        done=ui.UiState(targets={'cli':ui.UiSlot(operations={'cli.collect':ui.UiOperationState(status='succeeded')})})
        request=ui.UiRequest('nested','collection.describe','urn:lianghua:ui:input:collection.describe:v1',{})
        burst='\n'.join(json.dumps(f) for f in [
            {'kind':'state','state':asdict(pending)}, {'kind':'request','request':request.to_dict()}])+'\n'
        final=json.dumps({'kind':'state','state':asdict(done)})+'\n'
        identity=ui.UiState(targets={'service':ui.UiSlot(messages=(ui.UiMessage(
            'service','resource','urn:service','urn:service',{'root':str(Path.cwd())}),))})
        identity_frame=json.dumps({'kind':'state','state':asdict(identity)})+'\n'
        script='import os,sys\nsys.stdin.readline()\nos.write(1,'+repr(identity_frame.encode())+')\nsys.stdin.readline()\nos.write(1,'+repr(burst.encode())+')\nsys.stdin.readline()\nos.write(1,'+repr(final.encode())+')\nsys.stdin.readline()\n'
        real_popen=subprocess.Popen;real_selector=selectors.DefaultSelector
        seen=[]
        def send(request):seen.append(request);return []
        class Ready:
            def __init__(self):self.inner=real_selector()
            def __enter__(self):return self
            def __exit__(self,*args):self.inner.close()
            def register(self,*args):return self.inner.register(*args)
            def select(self,timeout):
                events=self.inner.select(min(timeout,1))
                if not events:raise RuntimeError('buffered frame was not consumed')
                return events
        def popen(*args,**kwargs):return real_popen([sys.executable,'-c',script],**kwargs)
        selectors_created=[]
        def selector():
            selectors_created.append(True)
            return Ready()
        with patch.object(ui,'_send_backend',side_effect=send),patch.object(ui.subprocess,'Popen',side_effect=popen), \
                patch.object(ui.selectors,'DefaultSelector',side_effect=selector):
            state=ui.exchange(ui.UiAction('batch','invoke','cli',{'selector':'TEST:[2003,2012]'},'cli.collect'),on_state=lambda s:None)
        self.assertEqual(len(seen),1)
        self.assertEqual(state.targets['cli'].operations['cli.collect'].status,'succeeded')

class OfficialCatalogueTests(unittest.TestCase):
    def test_official_dates_and_retired_status_are_preserved(self):
        from collect.methods import Catalogue
        rows = [{'A_STOCK_CODE':'600005','COMPANY_ABBR':'武钢股份',
                 'LIST_DATE':'19990803','DELIST_DATE':'20170214'}]
        records = Catalogue.normalize('sh', False, rows, 2)
        self.assertEqual(records, [{'code':'sh.600005','code_name':'武钢股份',
            'ipoDate':'1999-08-03','outDate':'2017-02-14','type':'1','status':'0','raw_page':2}])
        with self.assertRaises(ValueError):
            Catalogue.normalize('sh', False, rows * 2, 0)
        with self.assertRaises(ValueError):
            Catalogue.normalize('sh', False, [{**rows[0], 'DELIST_DATE':'-'}], 0)

    def test_catalogue_publication_preserves_historical_codes(self):
        with tempfile.TemporaryDirectory() as folder:
            with contextlib.closing(DataBus(DataStore(Path(folder)))) as bus:
                methods = Methods(bus)
                source = {'id':'catalogue','method':'catalogue'}
                methods.publish(source, {'records':[{'code':'sz.000043','ipoDate':'1994-09-28'}], 'raw':[], 'scope':{'exchanges':['sz']}})
                methods.publish(source, {'records':[{'code':'sz.001914','ipoDate':'1994-09-28'}], 'raw':[], 'scope':{'exchanges':['sz']}})
                rows = methods.records(source)['records']
            self.assertEqual([row['code'] for row in rows], ['sz.000043','sz.001914'])

    def test_shenzhen_listed_fields_use_real_ipo(self):
        from collect.methods import Catalogue
        rows = [{'A股代码':'000001','A股简称':'平安银行','A股上市日期':'1991-04-03'}]
        record = Catalogue.normalize('sz', True, rows, 0)[0]
        self.assertEqual(record['ipoDate'], '1991-04-03')
        self.assertEqual(record['outDate'], '')
        self.assertEqual(record['status'], '1')

class CollectionEvidenceTests(unittest.TestCase):
    def test_catalogue_job_finishes_without_exporting_the_audit_log(self):
        with tempfile.TemporaryDirectory() as folder:
            with contextlib.closing(DataBus(DataStore(Path(folder)))) as bus:
                sources = Sources(bus)
                sources.register({'id': 'directory', 'name': 'Directory', 'method': 'fixture',
                    'frequency': 'snapshot', 'defaults': {}, 'params': {'key_fields': ['code']}})
                methods = Methods(bus, {'fixture': lambda _source, _request: {
                    'records': [{'code': 'sh.600000'}], 'raw': [], 'scope': {}}})
                methods.log({'snapshot_id': 'other', 'raw': [{'text': 'old provider response'}]})
                collect = Collect(sources, methods)
                scan = bus.scan

                def bounded_scan(query):
                    if query == TableQuery('collection_audit'):
                        raise OverflowError('full audit history exceeds the Arrow string buffer')
                    return scan(query)

                with patch.object(bus, 'scan', side_effect=bounded_scan), \
                     patch.object(methods, 'evidence', side_effect=MemoryError('audit history too large')):
                    job = collect.run({'source_id': 'directory'})
                    self.assertEqual(job['outcome'], 'succeeded', job['error'])
                    self.assertEqual(job['records'], 1)
                    self.assertTrue(job['snapshot_id'])
                    rows = list(methods.record_rows(sources.get('directory')))
                self.assertEqual(rows, [{'code': 'sh.600000'}])

    def test_evidence_resolves_snapshot_and_record_without_mixing_sources(self):
        from collect.methods import _sha256
        with tempfile.TemporaryDirectory() as folder:
            with contextlib.closing(DataBus(DataStore(Path(folder)))) as bus:
                methods = Methods(bus)
                record = {'code': 'sh.600000'}
                event = {'snapshot_id': 'version', 'raw': [{'provider': 'official'}],
                         'incoming': [{'record_hash': _sha256(record), 'raw_page': 0}]}
                other = {'snapshot_id': 'announcement', 'raw': [{'text': 'original extracted document'}],
                         'incoming': []}
                methods.log(other)
                methods.log(event)
                self.assertEqual(methods.evidence('version'), event)
                self.assertEqual(methods.record_evidence(record), event['raw'])
                self.assertEqual(methods.evidence('announcement'), other)
                self.assertEqual(methods.evidence('unknown'), {})

    def test_immutable_snapshot_evidence_is_read_once_but_a_miss_is_not_cached(self):
        with tempfile.TemporaryDirectory() as folder:
            with contextlib.closing(DataBus(DataStore(Path(folder)))) as bus:
                methods = Methods(bus)
                self.assertEqual(methods.evidence('version'), {})
                event = {'snapshot_id': 'version', 'raw': [{'provider': 'official'}], 'incoming': []}
                methods.log(event)
                with patch.object(bus, 'scan', wraps=bus.scan) as scan:
                    self.assertEqual(methods.evidence('version'), event)
                    # How many reads an immutable snapshot costs is an
                    # implementation detail; that the second lookup adds none
                    # is the property this test exists for.
                    reads = scan.call_count
                    self.assertGreaterEqual(reads, 1)
                    self.assertEqual(methods.evidence('version'), event)
                self.assertEqual(scan.call_count, reads)

    def test_publishing_a_record_does_not_read_the_audit_table(self):
        with tempfile.TemporaryDirectory() as folder:
            with contextlib.closing(DataBus(DataStore(Path(folder)))) as bus:
                methods = Methods(bus)
                source = {'id': 'example', 'method': 'fixture', 'params': {'key_fields': ['code']}}
                packet = {'records': [{'code': 'sh.600000', 'raw_page': 0}],
                          'raw': [{'source': 'official'}], 'scope': {}}
                with patch.object(bus, 'scan', wraps=bus.scan) as scan:
                    methods.publish(source, packet)
                self.assertNotIn(TableQuery('collection_audit'), [call.args[0] for call in scan.call_args_list])
                page=methods.records(source)
                self.assertEqual(page['records'], [{'code': 'sh.600000'}])
                self.assertEqual(page['raw'], packet['raw'])

class SinaDailyTests(unittest.TestCase):
    def request(self):
        return {'codes':['sz.000456'],'start':'2024-09-03','end':'2024-09-04',
                'fields':['open','high','low','close','volume','amount'],'adjustment':'3'}

    def rows(self):
        return [{'date':'2024-09-02T00:00:00.000Z','open':9.,'high':11.,'low':8.,'close':10.,'volume':1000,'amount':10000},
                {'date':'2024-09-03T00:00:00.000Z','open':10.,'high':12.,'low':9.,'close':11.,'volume':2000,'amount':21000,
                 'postVol':20,'postAmt':220},
                {'date':'2024-09-04T00:00:00.000Z','open':11.,'high':13.,'low':10.,'close':12.,'volume':3000,'amount':35000}]

    def test_raw_daily_preserves_units_and_selects_only_requested_days(self):
        from collect.methods import SinaDaily
        rows=SinaDaily.normalize('sz.000456',self.rows(),self.request())
        self.assertEqual([r['date'] for r in rows],['2024-09-03','2024-09-04'])
        self.assertEqual(rows[0]['volume'],2000)
        self.assertEqual(rows[0]['amount'],21000)
        self.assertNotIn('postVol',rows[0])
        self.assertNotIn('tradestatus',rows[0])
        self.assertEqual(rows[0]['code'],'sz.000456')

    def test_invalid_dates_prices_and_turnover_are_rejected_but_empty_ranges_are_valid(self):
        from collect.methods import SinaDaily
        cases=[self.rows()[::-1],self.rows()+[self.rows()[-1]], [{**self.rows()[1],'volume':0}],
               [{**self.rows()[1],'amount':float('nan')}],
               [{**self.rows()[1],'close':13}],
               [{**self.rows()[1],'date':'2024-09-33T00:00:00.000Z'}]]
        for rows in cases:
            with self.subTest(rows=rows),self.assertRaises(ValueError):
                SinaDaily.normalize('sz.000456',rows,self.request())
        for rows in ([], [self.rows()[0]]):
            self.assertEqual(SinaDaily.normalize('sz.000456',rows,self.request()), [])

    def test_js_identity_and_request_capability_are_checked_before_decoding_or_fetching(self):
        from collect.methods import SinaDaily
        with self.assertRaises(ValueError):SinaDaily.decode('sz.000456','var KLC_K2_sz000457="value";')
        for request in ({**self.request(),'adjustment':'2'}, {**self.request(),'fields':['isST']},
                        {**self.request(),'frequency':'w'}):
            with self.subTest(request=request),patch.object(SinaDaily,'get',side_effect=AssertionError('no request')):
                with self.assertRaises(ValueError):SinaDaily({}).collect(request)

    def test_registered_daily_method_uses_sina_and_existing_calendar_port(self):
        from collect.methods import DEFAULT_METHODS,SinaDaily
        self.assertIs(DEFAULT_METHODS['sina_daily'],SinaDaily)
        with tempfile.TemporaryDirectory() as folder:
            with contextlib.closing(DataBus(DataStore(Path(folder)))) as bus:
                calendar={'sessions':['2024-09-03','2024-09-04','2024-09-05'],
                          'coverage':[{'start':'2024-09-03','end':'2024-09-05'}]}
                bus.save_calendar('fixture', calendar)
                source={'id':'daily','method':'sina_daily','data_type':'daily','dataset_id':'fixture','calendar':'calendar.json'}
                packet={'records':[{'code':'sz.000456','date':'2024-09-03','open':10,'high':12,'low':9,'close':11,'volume':2000,'amount':21000}],
                        'raw':[{'provider':'sina'}],'scope':{}}
                with patch.object(SinaDaily,'collect',return_value=packet):
                    result=Methods(bus).fetch(source,self.request())
            self.assertEqual(result['calendar'],calendar)

    def test_trade_status_is_not_invented_and_observed_zero_turnover_is_preserved(self):
        from collect.methods import SinaDaily
        request={**self.request(),'fields':self.request()['fields']+['tradestatus']}
        result=SinaDaily.normalize('sz.000456',self.rows(),request)
        self.assertTrue(all('tradestatus' not in row for row in result))
        rows=[self.rows()[1],{**self.rows()[2],'volume':0,'amount':0}]
        result=SinaDaily.normalize('sz.000456',rows,request)
        self.assertEqual([row['date'] for row in result], ['2024-09-03','2024-09-04'])
        self.assertEqual((result[1]['volume'],result[1]['amount']), (0,0))
        self.assertNotIn('tradestatus', result[1])
        for values in ({'volume':0},{'amount':0},{'volume':-1,'amount':-1}):
            with self.subTest(values=values),self.assertRaises(ValueError):
                SinaDaily.normalize('sz.000456',[{**self.rows()[1],**values}],request)
