import asyncio
import ast
import importlib
import unittest
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from dataclasses import asdict


ui = importlib.import_module("frontend.ui-protocol")


class Port:
    def __init__(self, value):
        self.value = value
        self.calls = []

    def handle(self, operation, data):
        self.calls.append((operation, data))
        return self.value


def sse_frame(raw):
    """Parse one encoded SSE frame into its fields."""
    return dict(
        line.split(': ', 1)
        for line in raw.decode('utf-8').strip().split('\n')
        if ': ' in line
    )


class ProtocolBoundaryTests(unittest.TestCase):
    def test_frontend_catalog_matches_backend_and_local_collect(self):
        import subprocess
        from backend import export_operations
        root = Path(__file__).resolve().parents[1]
        script = "import {features} from './frontend/display/dist/features.mjs';console.log(JSON.stringify(features().operations.map(x=>x.operation)))"
        output = subprocess.check_output(['node', '--input-type=module', '-e', script], cwd=root, text=True)
        names = json.loads(output)
        self.assertEqual(len(names), len(set(names)))
        self.assertEqual(set(names), set(export_operations()) | {'cli.collect'})

    def test_collection_port_owns_collector_lifecycle_once(self):
        from backend import CollectionPort, Modules, Protocol
        class Collector:
            data = None
            def __init__(self): self.calls = []
            def start(self): self.calls.append("start")
            def close(self): self.calls.append("close")
        collector = Collector()
        port = CollectionPort(collector)
        backend = Protocol(Modules(Port({}), Port({}), port, Port({}), Port({})))
        backend.start()
        backend.close()
        self.assertEqual(collector.calls, ["start", "close"])

    def test_data_requests_do_not_enter_collection_port(self):
        from backend import Modules, Protocol
        sources, data = Port({}), Port({"ready": True})
        backend = Protocol(Modules(Port({}), Port({}), sources, data, Port({})))
        request = ui.UiRequest("data-1", "data.status", "urn:lianghua:ui:input:data.status:v1", {})
        messages = asyncio.run(backend.send(request))
        self.assertEqual(messages[0].data, {"ready": True})
        self.assertEqual(sources.calls, [])
        self.assertEqual(data.calls, [("data.status", {})])

    def test_retired_operations_are_rejected_without_aliases(self):
        from backend import Modules, Protocol
        ports = [Port({}) for _ in range(5)]
        backend = Protocol(Modules(*ports))
        for name in ("lake.status", "workbench.backtest"):
            request = ui.UiRequest("old-1", name, f"urn:lianghua:ui:input:{name}:v1", {})
            messages = asyncio.run(backend.send(request))
            self.assertEqual(messages[0].data["code"], "unknown_operation")
        self.assertTrue(all(not port.calls for port in ports))

    def test_http_transport_has_one_route_and_calls_only_backend_port(self):
        from frontend.web import create_app

        class Backend:
            def __init__(self):
                self.requests = []

            async def send(self, request):
                self.requests.append(request)
                return [ui.UiMessage(
                    "message-1", "resource", "urn:test:result",
                    "urn:lianghua:ui:output:data.status:v1", {"ok": True},
                    correlation_id=request.request_id,
                )]

        async def call(app, payload):
            body = json.dumps(payload).encode()
            sent = []

            async def receive():
                return {"type": "http.request", "body": body, "more_body": False}

            async def send(value):
                sent.append(value)

            scope = {
                "type": "http", "asgi": {"version": "3.0"}, "method": "POST",
                "path": "/api/protocol", "raw_path": b"/api/protocol",
                "query_string": b"", "headers": [(b"content-type", b"application/json"),
                                                 (b"host", b"127.0.0.1:8000")],
                "scheme": "http", "server": ("test", 80), "client": ("test", 1),
                "root_path": "",
            }
            await app(scope, receive, send)
            status = next(item["status"] for item in sent if item["type"] == "http.response.start")
            raw = b"".join(item.get("body", b"") for item in sent if item["type"] == "http.response.body")
            return status, json.loads(raw)

        backend = Backend()
        app = create_app(backend)
        request = ui.UiRequest(
            "request-1", "data.status", "urn:lianghua:ui:input:data.status:v1", {}
        )
        status, body = asyncio.run(call(app, request.to_dict()))

        self.assertEqual(status, 200)
        self.assertEqual(body[0]["correlation_id"], "request-1")
        self.assertEqual(backend.requests, [request])
        self.assertEqual(
            {route.path for route in app.routes if route.path.startswith("/api/")},
            {"/api/protocol", "/api/console/stream"},
        )

    def test_console_stream_uses_the_declared_operation_schema(self):
        # The directory validates input schema as urn:...:input:<operation>:v1.
        # A stream that hard-codes a different name looks fine until it connects.
        from importlib import import_module
        from backend import export_operations
        web = import_module("frontend.web")
        self.assertEqual(web.CONSOLE_OPERATION, "system.console")
        self.assertEqual(
            web.CONSOLE_SCHEMA,
            f"urn:lianghua:ui:input:{web.CONSOLE_OPERATION}:v1",
        )
        self.assertIn(web.CONSOLE_OPERATION, export_operations())

    def test_console_stream_pushes_each_snapshot_as_a_console_event(self):
        from frontend.web import console_events
        states = [{'at': 1.0, 'enabled': False}, {'at': 2.0, 'enabled': True}]
        expected = [dict(item) for item in states]

        async def read():
            return states.pop(0)

        async def take():
            stream = console_events(read, tick=0)
            return [await stream.__anext__() for _ in range(2)]

        first, second = (sse_frame(event) for event in asyncio.run(take()))
        self.assertEqual([first['event'], second['event']], ['console', 'console'])
        self.assertEqual([json.loads(first['data']), json.loads(second['data'])], expected)
        self.assertEqual([first['id'], second['id']], ['1000', '2000'])

    def test_console_stream_bounds_an_error_detail(self):
        from frontend.web import console_events

        async def read():
            raise ValueError('x' * 500)

        frame = sse_frame(asyncio.run(anext(console_events(read, tick=0))))
        self.assertEqual(frame['event'], 'error')
        self.assertEqual(json.loads(frame['data']), {'detail': 'x' * 200})

    def test_console_stream_shares_the_loopback_guard(self):
        # An EventSource is a GET: it gets no CORS preflight. The stream has to
        # refuse a foreign origin itself instead of becoming the open door.
        from starlette.requests import Request
        from frontend.web import _guard

        def request(host, origin=b""):
            headers = [(b"host", host)]
            if origin:
                headers.append((b"origin", origin))
            return Request({
                "type": "http", "asgi": {"version": "3.0"}, "method": "GET",
                "path": "/api/console/stream", "raw_path": b"/api/console/stream",
                "query_string": b"", "headers": headers,
                "scheme": "http", "server": ("test", 80), "client": ("test", 1),
                "root_path": "",
            })

        self.assertIsNotNone(_guard(request(b"evil.example:8000", b"https://evil.example")))
        self.assertIsNotNone(_guard(request(b"127.0.0.1:8000", b"https://evil.example")))
        self.assertIsNone(_guard(request(b"127.0.0.1:8000", b"http://localhost:5173")))

    def test_frontend_adapters_do_not_import_business_modules(self):
        root = Path(__file__).resolve().parents[1]
        forbidden = {
            "application", "core", "history_data", "lake", "protocol",
            "strategy", "tools",
        }
        for relative in ("frontend/web.py", "frontend/cli.py"):
            path = root / relative
            imports = []
            for node in ast.walk(ast.parse(path.read_text())):
                if isinstance(node, ast.ImportFrom):
                    imports.append((node.module or "").split(".")[0])
                elif isinstance(node, ast.Import):
                    imports.extend(alias.name.split(".")[0] for alias in node.names)
            self.assertFalse(forbidden.intersection(imports), (relative, imports))

    def test_kernel_and_browser_have_one_protocol_connection(self):
        root = Path(__file__).resolve().parents[1]
        kernel_importers = []
        for path in (root / "src").rglob("*.py"):
            for node in ast.walk(ast.parse(path.read_text())):
                if isinstance(node, ast.ImportFrom) and node.module == "core.kernel":
                    kernel_importers.append(path.relative_to(root).as_posix())
                elif isinstance(node, ast.Import) and any(alias.name == "core.kernel" for alias in node.names):
                    kernel_importers.append(path.relative_to(root).as_posix())
        self.assertEqual(kernel_importers, ["src/backend.py"])

    def test_framework_does_not_import_concrete_strategies(self):
        root = Path(__file__).resolve().parents[1]
        violations = []
        for folder in ("src", "frontend", "tools"):
            base = root / folder
            if not base.exists():
                continue
            for path in sorted(base.rglob("*.py")):
                rel = path.relative_to(root).as_posix()
                if rel.startswith("src/plugins/strategies/"):
                    continue
                tree = ast.parse(path.read_text(encoding="utf-8"), filename=rel)
                for node in ast.walk(tree):
                    if isinstance(node, ast.Import):
                        for alias in node.names:
                            if "plugins.strategies" in alias.name:
                                violations.append((rel, node.lineno, alias.name))
                    elif isinstance(node, ast.ImportFrom):
                        mod = node.module or ""
                        if "plugins.strategies" in mod:
                            violations.append((rel, node.lineno, mod))
        self.assertEqual(violations, [])

        source = (root / "frontend/web/src/main.tsx").read_text()
        self.assertIn("createBackend", source)
        self.assertIn("<App backend={backend}", source)

    def test_frontend_has_no_backend_api_package_or_business_routes(self):
        root = Path(__file__).resolve().parents[1]
        self.assertFalse(list((root / "frontend" / "api").glob("*.py")))
        routes = []
        for path in (root / "frontend").rglob("*.py"):
            tree = ast.parse(path.read_text())
            for node in ast.walk(tree):
                if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    continue
                for decorator in node.decorator_list:
                    if (isinstance(decorator, ast.Call)
                            and isinstance(decorator.func, ast.Attribute)
                            and decorator.func.attr in {"get", "post", "put", "patch", "delete"}
                            and decorator.args
                            and isinstance(decorator.args[0], ast.Constant)
                            and str(decorator.args[0].value).startswith(("/api/", "/healthz"))):
                        routes.append((path.relative_to(root).as_posix(), decorator.args[0].value))
        # The console stream is an explicit read-only exception: it carries the
        # same loopback guard and enters the backend through the same protocol,
        # but it is a GET so EventSource can hold it open without preflight.
        # ``/healthz`` is named here for the same reason: it is the serving
        # predicate a launcher asks, and a route outside this inventory would be
        # a route nobody reviewed.
        self.assertEqual(routes, [
            ("frontend/web.py", "/healthz"),
            ("frontend/web.py", "/api/console/stream"),
            ("frontend/web.py", "/api/protocol"),
        ])

    def test_operation_directory_is_the_single_public_operation_list(self):
        from backend import Modules, Protocol, build_protocol, export_operations

        operations = export_operations()
        self.assertEqual(set(operations), {
            "backtest.strategies", "backtest.prepare", "backtest.run",
            "backtest.submit", "backtest.job", "radar.scan", "radar.flow",
            "radar.intraday", "radar.daily", "radar.vix",
            "cli.backtest", "cli.predict", "service.info", "paper.report", "paper.advance",
            "collection.describe", "collection.inspect", "collection.run", "research.runs", "research.run", "research.benchmarks",
            "research.benchmark", "data.research_inputs", "collection.sources", "collection.sync",
            "collection.schedule", "collection.job", "collection.snapshot",
            "collection.evidence",
            "data.status", "data.search", "data.bars",
            "collection.start", "collection.current", "collection.stop",
            "collection.automatic", "collection.console", "system.console", "collection.set_automatic", "collection.merge",
            "collection.merge_job", "data.check", "collection.repair", "collection.repair_job",
        })
        self.assertEqual(operations["backtest.run"]["mode"], "write")
        self.assertEqual(operations["data.status"]["mode"], "read")
        modules = Modules(*(Port({}) for _ in range(5)))
        self.assertIsInstance(build_protocol(modules), Protocol)

    def test_send_routes_non_backtest_requests_to_the_declared_module_port(self):
        from backend import Modules, Protocol

        value = {"items": ["one"]}
        source = Port(value)
        protocol = Protocol(Modules(
            backtests=Port({}), research=Port({}), sources=source,
            data=Port({}), commands=Port({}),
        ))
        request = ui.UiRequest("request-1", "collection.sources", "urn:lianghua:ui:input:collection.sources:v1", {})

        messages = asyncio.run(protocol.send(request))

        self.assertEqual(len(messages), 1)
        self.assertEqual(messages[0].correlation_id, "request-1")
        self.assertEqual(messages[0].data, value)
        self.assertEqual(source.calls, [("collection.sources", {})])

    def test_service_info_reports_the_backend_project(self):
        from backend import CommandPort
        with TemporaryDirectory() as root:
            result = CommandPort(Path(root), Port({}), None).handle("service.info", {})
            self.assertEqual(result.data, {"root": str(Path(root).resolve())})

    def test_cli_backtest_uses_the_same_backtest_module_without_request_wrapper(self):
        from backend import CommandPort

        backtests = Port({"run_id": "shared", "trades_total": 1,
                          "trades": [{"symbol": "600009"}], "trace": {"frames": []}})
        with TemporaryDirectory() as root:
            path = Path(root) / "run.json"
            request = {
                "run_id": "shared",
                "module": "plugins.strategies.moving_average_cross", "params": {},
                "dataset_id": "history",
                "intervals": [{"start": "2020-01-01", "end": "2020-12-31"}],
                "initial_cash": "100000.00",
            }
            path.write_text(json.dumps(request))

            result = CommandPort(Path(root), backtests, __import__('storage').DataStore(Path(root))).handle(
                "cli.backtest", {"config": str(path), "root": str(root)}
            )

        result = result.data
        self.assertEqual(result["run_id"], "shared")
        self.assertEqual(result["intervals"], [{
            "index": 1, "name": None, "run_id": "shared-interval-0001",
            "result": {"run_id": "shared", "trades_total": 1},
        }])
        self.assertEqual(backtests.calls, [("backtest.run", {
            "run_id": "shared-interval-0001",
            "module": "plugins.strategies.moving_average_cross", "params": {},
            "dataset_id": "history", "start": "2020-01-01", "end": "2020-12-31",
            "initial_cash": "100000.00",
        })])

    def test_cli_predict_uses_account_dates_and_backtest_strategy_config(self):
        from backend import CommandPort

        backtests = Port({"signal_date": "2024-01-03", "orders": []})
        config = {"module": "plugins.strategies.moving_average_cross", "params": {},
                  "dataset_id": "history", "initial_cash": "100000",
                  "intervals": [{"start": "2020-01-01", "end": "2020-12-31"}]}
        account = {"start": "2024-01-02", "end": "2024-01-03", "pending": [], "days": []}
        with TemporaryDirectory() as root:
            config_path = Path(root) / "config.json"
            account_path = Path(root) / "account.json"
            config_path.write_text(json.dumps(config))
            account_path.write_text(json.dumps(account))
            value = CommandPort(Path(root), backtests, None).handle(
                "cli.predict", {"config": str(config_path), "account": str(account_path)})
        self.assertEqual(value.data, {"signal_date": "2024-01-03", "orders": []})
        request = backtests.calls[0][1]["request"]
        self.assertEqual(backtests.calls[0][0], "predict.run")
        self.assertNotIn("intervals", request)
        self.assertEqual((request["start"], request["end"]), ("2024-01-02", "2024-01-03"))
        self.assertNotIn("as_of", request)
        self.assertEqual(backtests.calls[0][1]["account"], account)

    def test_prediction_account_preserves_exact_values_and_rejects_bad_shares(self):
        from backend import _prediction_accounts

        day = {"at": "2024-01-03T15:00:00+08:00", "cash": "10000.01",
               "equity": "12000.01", "positions": {"sh.600000": 200},
               "sellable": {"sh.600000": 100}}
        data = {"start": "2024-01-03", "end": "2024-01-03", "pending": [], "days": [day]}
        accounts, pending = _prediction_accounts(data)
        snapshot = next(iter(accounts.values()))
        self.assertEqual(str(snapshot.cash), "10000.01")
        self.assertEqual(snapshot.positions["sh.600000"], 200)
        self.assertEqual(pending, [])
        for invalid in (True, -1, 1.5, "100"):
            bad = {**day, "positions": {"sh.600000": invalid}}
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                _prediction_accounts({**data, "days": [bad]})
        with self.assertRaises(ValueError):
            _prediction_accounts({**data, "days": [day, day]})

    def test_cli_intervals_keep_input_order_labels_and_single_range_payloads(self):
        from backend import CommandPort, PortResult

        class Results:
            def __init__(self):
                self.calls = []

            def handle(self, operation, data):
                self.calls.append((operation, data))
                return PortResult("resource", "result", "schema", {
                    "run_id": data["run_id"], "effective_config": {
                        "start": data["start"], "end": data["end"],
                    },
                })

        backtests = Results()
        with TemporaryDirectory() as root:
            path = Path(root) / "run.json"
            path.write_text(json.dumps({
                "run_id": "batch", "module": "plugins.strategies.moving_average_cross",
                "params": {"fast_window": 1}, "dataset_id": "history",
                "initial_cash": "100000", "intervals": [
                    {"name": "甲", "start": "2025-01-01", "end": "2025-01-31"},
                    {"name": "甲", "start": "2024-01-01", "end": "2024-12-31"},
                    {"start": "2024-06-01", "end": "2024-09-01"},
                ],
            }))
            result = CommandPort(Path(root), backtests, __import__("storage").DataStore(Path(root))).handle(
                "cli.backtest", {"config": str(path)}
            )

        result = result.data
        self.assertEqual(result["run_id"], "batch")
        self.assertEqual([item["index"] for item in result["intervals"]], [1, 2, 3])
        self.assertEqual([item["name"] for item in result["intervals"]], ["甲", "甲", None])
        self.assertEqual([call[1]["run_id"] for call in backtests.calls], [
            "batch-interval-0001", "batch-interval-0002", "batch-interval-0003",
        ])
        self.assertEqual([(call[1]["start"], call[1]["end"]) for call in backtests.calls], [
            ("2025-01-01", "2025-01-31"),
            ("2024-01-01", "2024-12-31"),
            ("2024-06-01", "2024-09-01"),
        ])
        self.assertTrue(all("intervals" not in call[1] for call in backtests.calls))

    def test_cli_validates_every_interval_before_calling_backtest_port(self):
        from backend import CommandPort

        backtests = Port({"run_id": "unused"})
        with TemporaryDirectory() as root:
            path = Path(root) / "run.json"
            path.write_text(json.dumps({
                "run_id": "batch", "module": "plugins.strategies.moving_average_cross",
                "params": {}, "dataset_id": "history", "initial_cash": "100000",
                "intervals": [
                    {"start": "2020-01-01", "end": "2020-01-02"},
                    {"name": "乙", "start": "bad-date", "end": "2020-01-03"},
                ],
            }))
            with self.assertRaises(ValueError) as caught:
                CommandPort(Path(root), backtests, __import__("storage").DataStore(Path(root))).handle(
                    "cli.backtest", {"config": str(path)}
                )

        self.assertIn("interval 2", str(caught.exception))
        self.assertIn("乙", str(caught.exception))
        self.assertIn("batch-interval-0002", str(caught.exception))
        self.assertEqual(backtests.calls, [])

    def test_cli_rejects_legacy_ranges_and_search_without_running(self):
        from backend import CommandPort

        backtests = Port({"run_id": "unused"})
        with TemporaryDirectory() as root:
            path = Path(root) / "run.json"
            base = {
                "run_id": "batch", "module": "plugins.strategies.moving_average_cross",
                "params": {}, "dataset_id": "history", "initial_cash": "100000",
                "intervals": [{"start": "2020-01-01", "end": "2020-01-02"}],
            }
            command = CommandPort(Path(root), backtests, __import__("storage").DataStore(Path(root)))
            for extra in (
                {"start": "2020-01-01", "end": "2020-01-02"},
                {"validation": {"start": "2020-01-03", "end": "2020-01-04"}},
                {"out_of_sample": {"start": "2020-01-03", "end": "2020-01-04"}},
                {"search": {}},
            ):
                with self.subTest(extra=extra):
                    path.write_text(json.dumps({**base, **extra}))
                    with self.assertRaises(ValueError):
                        command.handle("cli.backtest", {"config": str(path)})

        self.assertEqual(backtests.calls, [])

    def test_cli_prevalidates_batch_and_interval_run_ids_before_running(self):
        # A batch id is parsed once, before the first interval starts, so a name
        # the lake cannot hold fails fast instead of half-way through a batch.
        from backend import CommandPort

        backtests = Port({"run_id": "unused"})
        with TemporaryDirectory() as root:
            path = Path(root) / "run.json"
            base = {
                "module": "plugins.strategies.moving_average_cross", "params": {},
                "dataset_id": "history", "initial_cash": "100000",
                "intervals": [{"start": "2020-01-01", "end": "2020-01-02"}],
            }
            command = CommandPort(Path(root), backtests, __import__("storage").DataStore(Path(root)))
            for run_id in ("../escape", ".hidden", "x" * 300, "  padded  "):
                with self.subTest(run_id=run_id):
                    path.write_text(json.dumps({**base, "run_id": run_id}))
                    with self.assertRaises(ValueError):
                        command.handle("cli.backtest", {"config": str(path)})

        self.assertEqual(backtests.calls, [])

    def test_both_entry_points_parse_a_run_identity_the_same_way(self):
        # The UI runs a backtest through backtest.run, not through the CLI. One
        # rule at the boundary is what keeps the two from drifting apart.
        from protocol import parse_backtest_request

        request = {
            "module": "plugins.strategies.moving_average_cross", "params": {},
            "dataset_id": "history", "initial_cash": "100000",
            "start": "2020-01-01", "end": "2020-01-02",
        }
        for run_id in ("../escape", ".hidden", "x" * 300, "  padded  ",
                       "\u202eevil", "\uff52\uff55\uff4e"):
            with self.subTest(run_id=run_id):
                with self.assertRaises(ValueError):
                    parse_backtest_request({**request, "run_id": run_id})
        for run_id in ("batch-failure-interval-0002", "中文跑批", "run.01"):
            with self.subTest(run_id=run_id):
                self.assertEqual(
                    parse_backtest_request({**request, "run_id": run_id}).run_id, run_id)

    def test_cli_stops_after_failure_and_saves_completed_results_with_failure_context(self):
        from protocol import BacktestError
        from backend import CommandPort, PortResult, Research
        from storage import DataStore

        class FailingPort:
            def __init__(self):
                self.calls = []

            def handle(self, operation, data):
                self.calls.append(data)
                if data["run_id"].endswith("0002"):
                    raise BacktestError("run_failed", "fixture failure")
                return PortResult("resource", "result", "schema", {"run_id": data["run_id"]})

        backtests = FailingPort()
        with TemporaryDirectory() as root:
            root = Path(root)
            path = root / "run.json"
            path.write_text(json.dumps({
                "run_id": "batch-failure", "module": "plugins.strategies.moving_average_cross",
                "params": {}, "dataset_id": "history", "initial_cash": "100000",
                "intervals": [
                    {"name": "甲", "start": "2024-01-01", "end": "2024-01-31"},
                    {"name": "乙", "start": "2024-02-01", "end": "2024-02-29"},
                    {"name": "丙", "start": "2025-01-01", "end": "2025-01-31"},
                ],
            }))
            data = DataStore(root)
            with self.assertRaises(BacktestError) as caught:
                CommandPort(root, backtests, data).handle("cli.backtest", {"config": str(path)})

            # The failure record lives in the lake, not in a file next to the config.
            saved = Research(data).rows("run_failures", "batch-failure")[0]

        self.assertEqual(len(backtests.calls), 2)
        self.assertEqual(caught.exception.code, "interval_failed")
        self.assertIn("interval 2", str(caught.exception))
        self.assertIn("乙", str(caught.exception))
        self.assertIn("batch-failure-interval-0002", str(caught.exception))
        self.assertEqual(saved["partial"]["failed"], {
            "index": 2, "name": "乙", "run_id": "batch-failure-interval-0002",
        })
        self.assertEqual(saved["partial"]["completed"][0]["result"], {
            "run_id": "batch-failure-interval-0001",
        })

    def test_cli_busy_preserves_retryable_error_and_does_not_save_failed_record(self):
        from protocol import BacktestError
        from backend import CommandPort, Research
        from storage import DataStore

        class BusyPort:
            def __init__(self):
                self.calls = []

            def handle(self, operation, data):
                self.calls.append(data)
                raise BacktestError("busy", "kernel already has an active run")

        backtests = BusyPort()
        with TemporaryDirectory() as root:
            root = Path(root)
            path = root / "run.json"
            path.write_text(json.dumps({
                "run_id": "batch-busy", "module": "plugins.strategies.moving_average_cross",
                "params": {}, "dataset_id": "history", "initial_cash": "100000",
                "intervals": [
                    {"name": "甲", "start": "2024-01-01", "end": "2024-01-31"},
                    {"name": "乙", "start": "2024-02-01", "end": "2024-02-29"},
                ],
            }))
            data = DataStore(root)
            with self.assertRaises(BacktestError) as caught:
                CommandPort(root, backtests, data).handle("cli.backtest", {"config": str(path)})

            # A retryable refusal is not a run outcome, so nothing is recorded.
            self.assertEqual(Research(data).rows("run_failures", "batch-busy"), [])

        self.assertEqual(caught.exception.code, "busy")
        self.assertIn("interval 1", str(caught.exception))
        self.assertIn("甲", str(caught.exception))
        self.assertIn("batch-busy-interval-0001", str(caught.exception))
        self.assertEqual(len(backtests.calls), 1)

    def test_backtest_port_is_the_only_protocol_owned_kernel_adapter(self):
        from backend import KernelBacktestPort, Modules, Protocol
        from market import DataBus
        from storage import DataStore
        from tests.history_fixture import make_snapshot
        from plugins.data import Settlement

        with TemporaryDirectory() as root:
            root = Path(root)
            config = make_snapshot(root)
            bus = DataBus(DataStore(root))
            protocol = Protocol(Modules(
                backtests=KernelBacktestPort(bus, Settlement),
                research=Port({}), sources=Port({}), data=Port({}), commands=Port({}),
            ))
            request = ui.UiRequest(
                "request-2", "backtest.run", "urn:lianghua:ui:input:backtest.run:v1",
                {"run_id": "one", "module": "plugins.strategies.breadth_low_amount_reversal",
                 "params": {"positions": 4}, "dataset_id": "fixture",
                 "start": "2020-01-31", "end": "2020-02-04",
                 "initial_cash": "100000"},
            )

            messages = asyncio.run(protocol.send(request))

        self.assertEqual(len(messages), 1)
        self.assertEqual(messages[0].kind, "resource")
        self.assertEqual(messages[0].correlation_id, "request-2")
        self.assertEqual(messages[0].data["run_id"], "one")

    def test_unknown_operation_is_a_problem_without_calling_any_module(self):
        from backend import Modules, Protocol

        ports = [Port({}) for _ in range(5)]
        protocol = Protocol(Modules(*ports))
        request = ui.UiRequest("request-3", "unknown.operation", "urn:unknown", {})

        messages = asyncio.run(protocol.send(request))

        self.assertEqual(messages[0].kind, "problem")
        self.assertEqual(messages[0].data["code"], "unknown_operation")
        self.assertTrue(all(not port.calls for port in ports))

    def test_module_failure_is_a_protocol_problem(self):
        from backend import Modules, Protocol

        class Broken(Port):
            def handle(self, operation, data):
                raise RuntimeError("storage is unavailable")

        protocol = Protocol(Modules(
            backtests=Port({}), research=Port({}), sources=Broken({}),
            data=Port({}), commands=Port({}),
        ))
        request = ui.UiRequest("request-4", "collection.sources", "urn:lianghua:ui:input:collection.sources:v1", {})

        messages = asyncio.run(protocol.send(request))

        self.assertEqual(messages[0].kind, "problem")
        self.assertEqual(messages[0].data["code"], "module_failed")
        self.assertEqual(messages[0].schema, "urn:lianghua:ui:problem:v1")
