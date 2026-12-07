"""Development services start only after their dependencies are ready."""

import json
import os
import socket
import subprocess
import sys
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import dev


class DevTests(unittest.TestCase):
    def test_waits_until_server_accepts_connections(self):
        with socket.socket() as server:
            server.bind(("127.0.0.1", 0))
            address = server.getsockname()
            with subprocess.Popen(
                [sys.executable, "-c", """
import socket, sys, time
server = socket.socket(fileno=int(sys.argv[1]))
time.sleep(0.1)
server.listen()
print('ready', flush=True)
sys.stdin.read()
""", str(server.fileno())],
                pass_fds=(server.fileno(),), stdin=subprocess.PIPE,
                stdout=subprocess.PIPE, text=True,
            ) as process:
                try:
                    dev.wait_for_port(process, *address, timeout=5)
                    self.assertEqual(process.stdout.readline().strip(), "ready")
                    self.assertIsNone(process.poll())
                finally:
                    process.stdin.close()
                    process.wait(timeout=5)

    def test_reports_backend_exit_without_waiting_for_port(self):
        with subprocess.Popen([sys.executable, "-c", "raise SystemExit(7)"]) as process:
            process.wait(timeout=5)
            with self.assertRaisesRegex(RuntimeError, "7"):
                dev.wait_for_port(process, "127.0.0.1", 0, timeout=5)

    def test_stops_waiting_when_server_never_listens(self):
        with socket.socket() as server:
            server.bind(("127.0.0.1", 0))
            with subprocess.Popen(
                [sys.executable, "-c", "import sys; sys.stdin.read()"],
                stdin=subprocess.PIPE,
            ) as process:
                try:
                    with self.assertRaises(TimeoutError):
                        dev.wait_for_port(process, *server.getsockname(), timeout=0)
                finally:
                    process.stdin.close()
                    process.wait(timeout=5)


class ServingPredicateTests(unittest.TestCase):
    """A port that accepts a connection is not a service that works.

    The launcher used to stop at the accept: whatever held 8000 was reported as
    "复用现有进程". A backend whose supervisor had died keeps its socket, so the
    launcher was announcing a corpse as healthy and the first real symptom came
    from a different program's stack trace.
    """

    def test_a_port_that_accepts_but_never_answers_is_not_serving(self):
        with socket.socket() as listener:
            listener.bind(('127.0.0.1', 0))
            listener.listen(1)                       # accepts, never replies
            port = listener.getsockname()[1]
            service = dev.Service('后端', '127.0.0.1', port)
            state, evidence = dev.probe(service, dev.backend_serving, Path('.'))
        self.assertEqual(state, dev.IMPOSTOR)
        self.assertIn('healthz', evidence)

    def test_a_free_port_is_free(self):
        with socket.socket() as listener:
            listener.bind(('127.0.0.1', 0))
            port = listener.getsockname()[1]
        state, _evidence = dev.probe(dev.Service('后端', '127.0.0.1', port),
                                     dev.backend_serving, Path('.'))
        self.assertEqual(state, dev.FREE)

    def test_the_health_answer_is_read_against_this_checkout_catalog(self):
        with TemporaryDirectory() as folder:
            root = Path(folder).resolve()
            catalog = str((root / dev.CATALOG).resolve())
            app = _handler({'/healthz': (200, json.dumps(
                {'service': 'lianghua-backend', 'pid': 11, 'catalog': catalog,
                 'started_by': '终端'}))})
            with _server(app) as (host, port):
                ok, evidence = dev.backend_serving(host, port, root)
                self.assertTrue(ok, evidence)
                self.assertIn('pid=11', evidence)
                # Another checkout serving the same port names a different file,
                # and adopting it would point this UI at somebody else's data.
                other = root / 'other'
                ok, evidence = dev.backend_serving(host, port, other)
                self.assertFalse(ok)
                self.assertIn('另一个 checkout', evidence)

    def test_a_non_vite_listener_does_not_pass_for_the_frontend(self):
        app = _handler({'/healthz': (200, '{"service":"something-else"}')})
        with _server(app) as (host, port):
            ok, evidence = dev.frontend_serving(host, port, Path('.'))
        self.assertFalse(ok)
        self.assertIn('vite', evidence)

    def test_a_vite_dev_server_serving_our_index_passes(self):
        app = _handler({'/@vite/client': (200, 'export function createHotContext() {}'),
                        '/': (200, '<script type="module" src="/src/main.tsx"></script>')})
        with _server(app) as (host, port):
            ok, evidence = dev.frontend_serving(host, port, Path('.'))
        self.assertTrue(ok, evidence)


class SupervisorTests(unittest.TestCase):
    def test_a_task_scoped_supervisor_is_named(self):
        self.assertEqual(dev.ephemeral_markers({}), [])
        self.assertEqual(dev.ephemeral_markers({'SANDBOX_CENTER_UID': 'x'}),
                         ['SANDBOX_CENTER_UID'])
        self.assertEqual(dev.ephemeral_markers({
            'CODEBUDDY_SANDBOX_BROKER_EXECUTION_ATTEMPT_ID': 'a',
            'SANDBOX_CENTER_UID': 'b'}), list(dev.EPHEMERAL))

    def test_starting_a_resident_service_inside_a_task_is_refused(self):
        # The parent's credential expires with the task; the child keeps the
        # socket and loses file access, which is exactly the corpse the serving
        # predicate now catches. Refusing to create it beats diagnosing it.
        with patch.dict(os.environ, {'SANDBOX_CENTER_UID': 'x'}):
            with patch('dev.subprocess.Popen') as popen:
                self.assertEqual(dev.main([]), 2)
        popen.assert_not_called()

    def test_status_reports_a_corpse_as_such_and_names_the_port(self):
        with patch('dev.probe', side_effect=[(dev.IMPOSTOR, '/healthz 无有效响应（0）'),
                                             (dev.FREE, '端口空闲')]), \
                patch('dev.owner', return_value=('46839', 'node vite')):
            printed, errors = _capture(dev.status, Path('.'))
        self.assertIn('假死', printed)
        self.assertIn('8000', printed)
        self.assertIn('46839', printed)
        self.assertIn('不是我们的服务', errors)
        self.assertIn('未运行：前端', errors)

    def test_status_calls_an_idle_port_idle_not_a_fault(self):
        # 空闲和假死是两件事：把"没启动"说成"假死"，会让人去查一个不存在的问题。
        with patch('dev.probe', return_value=(dev.FREE, '端口空闲')):
            printed, errors = _capture(dev.status, Path('.'))
        self.assertNotIn('假死', printed + errors)
        self.assertIn('未运行：后端', errors)


def _capture(function, *arguments):
    """Run ``function`` and return what it wrote to stdout and stderr."""
    import contextlib
    import io

    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        function(*arguments)
    return out.getvalue(), err.getvalue()


class _Routes(BaseHTTPRequestHandler):
    """A loopback server that answers only the paths it was given."""

    routes: dict = {}

    def do_GET(self):
        status, body = self.routes.get(self.path, (404, ''))
        payload = body.encode()
        self.send_response(status)
        self.send_header('Content-Type', 'text/html')
        self.send_header('Content-Length', str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *arguments):
        pass


def _handler(routes):
    return type('Handler', (_Routes,), {'routes': routes})


class _server:
    """Run a handler on a free loopback port for the duration of a test."""

    def __init__(self, handler):
        self.server = ThreadingHTTPServer(('127.0.0.1', 0), handler)

    def __enter__(self):
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        return self.server.server_address

    def __exit__(self, *arguments):
        self.server.shutdown()
        self.server.server_close()


if __name__ == "__main__":
    unittest.main()
