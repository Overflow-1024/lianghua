import io
import os
import unittest
from unittest import mock

import tests.quarantine as quarantine


class QuarantineTests(unittest.TestCase):
    def test_parked_tests_skip_by_default_and_run_when_explicitly_unparked(self):
        calls = []

        def probe():
            # skipIf reads the flag when the method is defined, so the class
            # must be built inside each environment, not once at module load.
            class Probe(unittest.TestCase):
                @quarantine.parked('过时断言，等待复活条件')
                def test_parked(self):
                    calls.append('ran')

                def test_live(self):
                    calls.append('live')

            return unittest.TestSuite((Probe('test_parked'), Probe('test_live')))

        def run():
            # Keep the nested runner's summary out of the outer suite's log.
            return unittest.TextTestRunner(stream=io.StringIO(), verbosity=0).run(probe())

        with mock.patch.dict(os.environ, {}, clear=True):
            result = run()
            self.assertEqual(len(result.skipped), 1)
            self.assertEqual(calls, ['live'])

        calls.clear()
        with mock.patch.dict(os.environ, {'LIANGHUA_QUARANTINE': 'off'}):
            result = run()
            self.assertEqual(len(result.skipped), 0)
            self.assertEqual(calls, ['ran', 'live'])

    def test_only_an_explicit_off_value_unparks(self):
        # A stray truthy-looking value must not silently unmask a parked test.
        for value in ('1', 'true', 'yes', '', 'maybe'):
            with self.subTest(value=value), mock.patch.dict(
                    os.environ, {'LIANGHUA_QUARANTINE': value}):
                self.assertTrue(
                    quarantine.parked('x')(lambda self: None).__unittest_skip__)


if __name__ == '__main__':
    unittest.main()
