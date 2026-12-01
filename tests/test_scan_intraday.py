"""The one-shot scan must batch its fetch and decide on cross-section breadth."""
from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))
sys.path.insert(0, str(ROOT / "src"))

import scan_intraday as scan  # noqa: E402
from collect.intraday import u_shape_buckets  # noqa: E402


def _session(amounts):
    return [{"date": "2026-11-27", "time": f"t{i}", "code": "",
             "amount": float(a)} for i, a in enumerate(amounts)]


class FakeBaostock:
    """Record fetch calls; return a session where `burst_codes` have a burst."""

    def __init__(self, *, burst_codes, config=None):
        self.calls = []
        self.burst_codes = set(burst_codes)

    def collect(self, request):
        self.calls.append(request)
        base = [1.0] * 48
        for i in range(6, 12):  # an in-session window, net of U shape
            base[i] = 6.0
        flat = [1.0] * 48
        records = []
        for code in request["codes"]:
            profile = base if code in self.burst_codes else flat
            records.extend({**row, "code": code}
                           for row in _session(profile))
        return {"records": records, "raw": []}


class ScanIntradayTests(unittest.TestCase):
    def test_batches_all_codes_in_one_fetch(self):
        made = []

        def factory(config):
            handler = FakeBaostock(burst_codes=["sh.510300"], config=config)
            made.append(handler)
            return handler

        original = scan.BaostockDaily
        scan.BaostockDaily = factory
        try:
            report = scan.scan("2026-11-27", codes=["a", "b", "c"])
        finally:
            scan.BaostockDaily = original
        self.assertEqual(len(made), 1)
        self.assertEqual(made[0].calls[0]["codes"], ["a", "b", "c"])

    def test_breadth_gate_signals_only_when_enough_funds_burst(self):
        codes = [f"c{i}" for i in range(6)]

        def factory(config):
            return FakeBaostock(burst_codes=codes[:3], config=config)

        original = scan.BaostockDaily
        scan.BaostockDaily = factory
        try:
            report = scan.scan("2026-11-27", codes=codes, min_breadth=5)
            self.assertFalse(report["signal"])
            self.assertEqual(report["burst_count"], 3)
            report = scan.scan("2026-11-27", codes=codes, min_breadth=3)
            self.assertTrue(report["signal"])
        finally:
            scan.BaostockDaily = original

    def test_incomplete_session_is_skipped_not_scored(self):
        class Partial(FakeBaostock):
            def collect(self, request):
                records = []
                for code in request["codes"]:
                    records.extend({**row, "code": code}
                                   for row in _session([1.0] * 10))
                return {"records": records, "raw": []}

        original = scan.BaostockDaily
        scan.BaostockDaily = lambda config: Partial(burst_codes=[], config=config)
        try:
            report = scan.scan("2026-11-27", codes=["a", "b"])
        finally:
            scan.BaostockDaily = original
        self.assertEqual(report["scored_count"], 0)
        self.assertEqual(len(report["errors"]), 2)

    def test_fetch_failure_returns_clean_no_signal(self):
        class Broken:
            def __init__(self, config):
                pass

            def collect(self, request):
                raise RuntimeError("proxy down")

        original = scan.BaostockDaily
        scan.BaostockDaily = Broken
        try:
            report = scan.scan("2026-11-27", codes=["a"])
        finally:
            scan.BaostockDaily = original
        self.assertFalse(report["signal"])
        self.assertEqual(report["errors"][0]["error"], "proxy down")


if __name__ == "__main__":
    unittest.main()
