"""The trial audit must not let a search grade its own homework."""
import json
import math
import tempfile
import unittest
from pathlib import Path

import sys
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / 'tools'))

import trial_audit


class ExpectedMaxTests(unittest.TestCase):
    def test_more_trials_raise_the_luck_line(self):
        low = trial_audit.expected_max_sharpe(0.5, 0.6, 2)
        high = trial_audit.expected_max_sharpe(0.5, 0.6, 200)
        self.assertLess(low, high)

    def test_single_trial_has_no_selection_effect(self):
        self.assertAlmostEqual(trial_audit.expected_max_sharpe(0.9, 0.7, 1), 0.9)

    def test_no_dispersion_means_no_inflation(self):
        self.assertAlmostEqual(trial_audit.expected_max_sharpe(0.9, 0.0, 50), 0.9)


class ProbabilisticSharpeTests(unittest.TestCase):
    def test_short_sample_cannot_be_significant(self):
        self.assertEqual(trial_audit.probabilistic_sharpe(3.0, 0.0, 2), 0.0)

    def test_beating_the_benchmark_raises_the_probability(self):
        weak = trial_audit.probabilistic_sharpe(0.5, 1.0, 1000)
        strong = trial_audit.probabilistic_sharpe(2.0, 1.0, 1000)
        self.assertLess(weak, 0.05)
        self.assertGreater(strong, 0.95)


class AuditTests(unittest.TestCase):
    def _write(self, root, name, runs):
        directory = root / name
        directory.mkdir(parents=True)
        (directory / 'summary.json').write_text(json.dumps({'name': name, 'runs': runs}))

    def test_winner_below_the_luck_line_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for index in range(12):
                self._write(root, f'exp{index:02d}', {
                    f'run-interval-{index:04d}': {
                        'start': '2022-01-01T00:00:00+00:00',
                        'end': '2026-10-13T23:59:59+00:00',
                        'metrics': {'sharpe': 0.4 + 0.04 * index, 'observations': 900},
                    }})
            report = trial_audit.audit(trial_audit.collect(root))
            self.assertEqual(len(report), 1)
            item = report[0]
            self.assertEqual(item['trials'], 12)
            self.assertGreater(item['luck_sharpe'], item['mean_sharpe'])
            self.assertLess(item['probability'], 0.95)

    def test_intervals_are_audited_separately(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._write(root, 'a', {
                'r1': {'start': '2014-01-01', 'end': '2017-12-31',
                       'metrics': {'sharpe': 1.0, 'observations': 900}},
                'r2': {'start': '2022-01-01', 'end': '2026-10-13',
                       'metrics': {'sharpe': 0.3, 'observations': 900}},
            })
            report = trial_audit.audit(trial_audit.collect(root))
            self.assertEqual(len(report), 2)
            self.assertTrue(all(item['trials'] == 1 for item in report))

    def test_empty_root_is_not_silently_successful(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(trial_audit.collect(Path(tmp)), [])

    def test_missing_sharpe_is_skipped(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._write(root, 'a', {
                'r1': {'start': '2022-01-01', 'end': '2026-10-13', 'metrics': {}},
                'r2': {'start': '2022-01-01', 'end': '2026-10-13',
                       'metrics': {'sharpe': 0.7, 'observations': 500}},
            })
            rows = trial_audit.collect(root)
            self.assertEqual(len(rows), 1)
            self.assertTrue(math.isclose(rows[0]['sharpe'], 0.7))


if __name__ == '__main__':
    unittest.main()
