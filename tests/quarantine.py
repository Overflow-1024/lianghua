"""Recoverable parking area for tests whose assertion no longer matches today's product.

A red test is information, not noise to delete on sight. Park it with a reason
and a revival condition instead. Set ``LIANGHUA_QUARANTINE=off`` to run the
parked tests again, so a future change can be checked against them before
anyone deletes them.

This is deliberately not ``pytest.mark.skip``: the suite uses unittest, and
``unittest.skipIf`` is the official capability already in the standard library.
"""
from __future__ import annotations

import os
import unittest

# Explicit opt-out only: a typo in the value must not silently unpark tests.
_OFF = frozenset({'0', 'off', 'false', 'no'})


def parked(reason: str):
    """Skip unless LIANGHUA_QUARANTINE is explicitly switched off."""
    disabled = os.environ.get('LIANGHUA_QUARANTINE', 'on').strip().lower() not in _OFF
    return unittest.skipIf(disabled, reason)
