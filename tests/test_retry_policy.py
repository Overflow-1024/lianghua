"""Retry policy and provider-fallback contract.

The scheduler used to wait a flat five minutes after any failure, which turned
a suspended stock into a job that returned to the queue forever. These tests
pin the three-way split that replaced it: the wire earns a retry, the market
gets its silence accepted, and anything unrecognised waits instead of spinning.
"""

import unittest
from unittest.mock import patch

from collect.core import RETRY_BASE, RETRY_CAP, RETRY_LIMIT, retry_delay, retry_verdict
from collect.sources import Sources


class RetryVerdictTests(unittest.TestCase):
    def test_wire_failures_earn_a_retry(self):
        for text in ('SSLError: UNEXPECTED_EOF_WHILE_READING',
                     'HTTPSConnectionPool: Max retries exceeded with url',
                     'URLError: <urlopen error timed out>',
                     'ConnectionResetError: connection reset by peer',
                     'CollectionError: 网络接收错误。'):
            self.assertEqual(retry_verdict(text), 'retry', text)

    def test_market_silence_is_an_answer_not_a_failure(self):
        # A suspended or delisted stock legitimately returns nothing. Asking
        # again, or asking a rival provider, cannot manufacture a bar.
        self.assertEqual(
            retry_verdict('CollectionError: daily source has no observations in the requested range'),
            'fact')
        self.assertEqual(
            retry_verdict('300114: security is not in the registered catalogue'),
            'fact')

    def test_an_expired_broker_capability_blocks_the_whole_source(self):
        # The proxy address is inherited by every child; the capability that
        # makes it work dies with the session that issued it. Left as a per-code
        # error it would fail 5224 securities one at a time.
        from collect.methods import source_block

        class BrokerProtocolError(RuntimeError):
            pass

        self.assertEqual(
            source_block(BrokerProtocolError('execution capability 已过期')),
            'proxy_unavailable')
        self.assertEqual(source_block(RuntimeError('upstream NameResolutionError')), 'dns_unavailable')
        self.assertIsNone(source_block(ValueError('one notice is required')))

    def test_unknown_failures_are_not_pretended_to_be_network_errors(self):
        self.assertEqual(retry_verdict('DataError: column type differs: date'), 'blocked')
        self.assertEqual(retry_verdict('OutOfMemoryException: failed to allocate'), 'blocked')
        self.assertEqual(retry_verdict(None), 'blocked')


class RetryDelayTests(unittest.TestCase):
    def test_backoff_grows_then_caps(self):
        with patch('collect.core.random.uniform', return_value=0):
            self.assertEqual(retry_delay(1), RETRY_BASE)
            self.assertEqual(retry_delay(2), RETRY_BASE * 2)
            # The fourth wait would be 2400s uncapped; the ceiling stops a long
            # outage from pushing the next attempt past the night.
            self.assertEqual(retry_delay(4), RETRY_CAP)

    def test_the_first_wait_is_exact_so_a_due_target_stays_due(self):
        # Schedulers compare next_at against an exact instant. Jitter on the
        # first wait would move a target off its own boundary.
        for sampled in (0, 4.5, 999):
            with patch('collect.core.random.uniform', return_value=sampled):
                self.assertEqual(retry_delay(1), RETRY_BASE)

    def test_later_waits_spread_out_without_lifting_the_ceiling(self):
        with patch('collect.core.random.uniform', return_value=30):
            self.assertEqual(retry_delay(2), RETRY_BASE * 2 + 30)

    def test_retries_end_instead_of_spinning_forever(self):
        self.assertIsNone(retry_delay(RETRY_LIMIT + 1))
        self.assertIsNone(retry_delay(RETRY_LIMIT + 40))


class _Registry:
    """The minimum a Sources instance needs: a registry it can read."""

    def __init__(self, sources):
        self.sources = sources

    def registry(self):
        return {'sources': self.sources}


class FallbackTests(unittest.TestCase):
    base = {'name': 'daily', 'method': 'sina_daily', 'frequency': 'daily',
            'defaults': {}, 'data_type': 'daily'}

    def sources(self, *descriptors):
        return Sources(_Registry(list(descriptors)))

    def test_declared_backups_come_back_in_priority_order(self):
        made = self.sources({**self.base, 'id': 'daily', 'default': True,
                             'fallback': ['eastmoney_daily', 'second']},
                            {**self.base, 'id': 'eastmoney_daily', 'default': False},
                            {**self.base, 'id': 'second', 'default': False})
        self.assertEqual([item['id'] for item in made.fallbacks('daily')],
                         ['eastmoney_daily', 'second'])

    def test_unknown_backups_are_skipped_rather_than_crashing(self):
        made = self.sources({**self.base, 'id': 'daily', 'default': True,
                             'fallback': ['ghost']})
        self.assertEqual(made.fallbacks('daily'), [])

    def test_a_source_without_backups_reports_none(self):
        made = self.sources({**self.base, 'id': 'daily', 'default': True})
        self.assertEqual(made.fallbacks('daily'), [])

    def test_fallback_must_be_a_list_of_identities(self):
        with self.assertRaises(TypeError):
            self.sources({**self.base, 'id': 'daily', 'default': True,
                          'fallback': 'eastmoney_daily'})


if __name__ == '__main__':
    unittest.main()


class SourcePollBackoffTests(unittest.TestCase):
    """A source-level poll must not become a one-minute retry loop."""

    def test_wire_failure_backs_off_and_success_clears_the_streak(self):
        import tempfile
        from pathlib import Path
        from collect.core import Collect, RETRY_BASE, RETRY_CAP
        from collect.methods import Methods
        from collect.sources import Sources
        from market import build_data

        with tempfile.TemporaryDirectory() as root:
            bus = build_data(Path(root))
            try:
                sources = Sources(bus)
                sources.register({'id': 'poll', 'name': 'Poll', 'method': 'fixture',
                                  'frequency': 'snapshot', 'defaults': {}})
                methods = Methods(bus)
                collect = Collect(sources, methods)
                try:
                    calls = []

                    def fail(*_):
                        calls.append('fail')
                        raise ConnectionRefusedError(61, 'Connection refused')

                    methods.handlers['fixture'] = fail
                    with patch('collect.core.time.time', return_value=1_700_000_000):
                        first = collect.schedule('poll', {'enabled': True, 'interval_seconds': 60})
                    collect._tick_source(first, 1_700_000_000 + 61)
                    saved = collect._state('collection_schedules', 'poll')
                    self.assertEqual(saved['failure_streak'], 1)
                    self.assertGreaterEqual(saved['next_at'] - (1_700_000_000 + 61), RETRY_BASE)
                    self.assertLessEqual(saved['next_at'] - (1_700_000_000 + 61), RETRY_CAP + 30)

                    methods.handlers['fixture'] = lambda *_: {
                        'records': [], 'raw': [], 'scope': {}}
                    collect._tick_source(saved, saved['next_at'])
                    after = collect._state('collection_schedules', 'poll')
                    self.assertEqual(after['failure_streak'], 0)
                    self.assertLessEqual(after['next_at'] - saved['next_at'], 61)
                finally:
                    collect.close()
            finally:
                bus.close()
