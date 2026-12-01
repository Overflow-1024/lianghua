"""A brokered proxy address is a lease, not a permanent route.

The service inherits the address at launch; the session that issued it can end
at any time. The old behaviour kept sending every provider call to the dead
port and reported the same outage once a minute. These tests pin the recovery:
probe the address, fall back to direct, and restore it when a new one answers.
"""

import os
import unittest
from contextlib import nullcontext

from collect import egress


class EgressTests(unittest.TestCase):
    def setUp(self):
        self.keys = tuple(egress._KEYS)
        self.saved = {key: os.environ.get(key) for key in self.keys}
        for key in self.keys:
            os.environ.pop(key, None)
        with egress._lock:
            egress._state.update(at=0.0, usable=None, saved={})

    def tearDown(self):
        for key in self.keys:
            os.environ.pop(key, None)
            if self.saved[key] is not None:
                os.environ[key] = self.saved[key]
        with egress._lock:
            egress._state.update(at=0.0, usable=None, saved={})

    def test_no_proxy_is_always_usable(self):
        self.assertTrue(egress.check(now=100, dial=lambda *a, **k: self.fail('no probe')))

    def test_dead_proxy_is_dropped_and_restored_when_a_new_one_answers(self):
        os.environ['HTTPS_PROXY'] = 'http://127.0.0.1:51175'
        os.environ['https_proxy'] = 'http://127.0.0.1:51175'

        def refused(address, **_):
            raise ConnectionRefusedError(61, 'Connection refused')

        self.assertFalse(egress.check(now=100, dial=refused))
        self.assertNotIn('HTTPS_PROXY', os.environ)
        self.assertNotIn('https_proxy', os.environ)
        # Cached for the TTL: no second probe inside the window.
        self.assertFalse(egress.check(now=150, dial=lambda *a, **k: self.fail('cached')))

        def alive(address, **_):
            self.assertEqual(address, ('127.0.0.1', 51175))
            return nullcontext()

        self.assertTrue(egress.check(now=200, dial=alive))
        self.assertEqual(os.environ['HTTPS_PROXY'], 'http://127.0.0.1:51175')
        self.assertEqual(os.environ['https_proxy'], 'http://127.0.0.1:51175')

    def test_a_live_proxy_is_left_alone(self):
        os.environ['HTTPS_PROXY'] = 'http://127.0.0.1:61745'
        self.assertTrue(egress.check(now=100, dial=lambda *a, **k: nullcontext()))
        self.assertEqual(os.environ['HTTPS_PROXY'], 'http://127.0.0.1:61745')
        self.assertFalse(egress._state['saved'])

    def test_probe_cost_is_paid_once_per_ttl(self):
        os.environ['HTTPS_PROXY'] = 'http://127.0.0.1:61745'
        calls = []

        def dial(address, **_):
            calls.append(address)
            return nullcontext()

        for now in (100, 100, 159.9, 160):
            egress.check(now=now, dial=dial)
        self.assertEqual(len(calls), 2)


if __name__ == '__main__':
    unittest.main()
