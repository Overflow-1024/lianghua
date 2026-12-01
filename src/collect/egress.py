"""Re-check the brokered egress address before a fetch, not once at import.

A brokered proxy is an address, not a capability: the process inherits the
address at launch and keeps it forever, while the session that issued it ends.
Every provider call then gets ``[Errno 61] Connection refused`` from the stale
port. The old code classified that as a per-source outage and retried it once a
minute, so one dead address produced a screenful of "采集失败" entries.

The fix is deliberately small. Probe the configured proxy with a TCP connect
(cheap, no HTTP, no provider traffic). If it is gone, drop the proxy variables
for this process so ``requests`` and ``urllib`` fall back to direct egress; all
registered providers are reachable directly. Restore the variables as soon as
a new proxy answers, so a session restart needs no service restart.

The probe is cached for ``TTL`` seconds: a fetch of 5,224 securities must not
turn into 5,224 port checks. Only the first call in each window pays it.
"""
from __future__ import annotations

import os
import socket
import threading
import time
from urllib.parse import urlsplit

TTL = 60
_TIMEOUT = 0.4
_KEYS = ('HTTP_PROXY', 'HTTPS_PROXY', 'ALL_PROXY', 'http_proxy', 'https_proxy', 'all_proxy')

_lock = threading.Lock()
_state = {'at': 0.0, 'usable': None, 'saved': {}}


def _proxy_address():
    for key in ('HTTPS_PROXY', 'https_proxy', 'ALL_PROXY', 'all_proxy',
                'HTTP_PROXY', 'http_proxy'):
        value = os.environ.get(key)
        if not value:
            continue
        parsed = urlsplit(value)
        if parsed.hostname and parsed.port:
            return parsed.hostname, parsed.port
    return None


def _answers(address, *, dial=socket.create_connection):
    if address is None:
        return True
    try:
        with dial(address, timeout=_TIMEOUT):
            return True
    except OSError:
        return False


def check(*, now=None, dial=socket.create_connection):
    """Return True when egress is usable; adjust proxy env when it is not."""
    current = time.monotonic() if now is None else now
    with _lock:
        if _state['usable'] is not None and current - _state['at'] < TTL:
            return _state['usable']
        address = _proxy_address()
        usable = _answers(address, dial=dial)
        if usable:
            for key, value in _state['saved'].items():
                os.environ[key] = value
            _state['saved'].clear()
        elif address is not None:
            for key in _KEYS:
                value = os.environ.pop(key, None)
                if value is not None:
                    _state['saved'][key] = value
        _state.update(at=current, usable=usable)
        return usable
