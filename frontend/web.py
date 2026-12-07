"""Single HTTP transport for the public UI protocol.

Business operations are not routes.  The transport accepts one ``UiRequest``
and forwards it to the injected ``BackendPort``.

Loopback is not a trust boundary.  Any page a person happens to have open can
POST to ``127.0.0.1``, and the browser will do it as a *simple request* — no
preflight, so no CORS decision is ever asked for — as long as the content type
is ``text/plain``.  Validating ``Host`` alone therefore guards the wrong door:
every one of those requests carries ``Host: 127.0.0.1:8000`` because that is
where it is going.  Four checks hold the boundary instead:

* ``Host`` must name the loopback interface.  This is what stops DNS rebinding,
  where the attacker keeps its own hostname and moves the address to loopback.
* an ``Origin``, when present, must be a loopback origin.  A cross-site request
  always carries one, so this is what stops the simple-request drive-by.
* the body must be declared ``application/json``.  Anything else is a media
  type browsers are willing to send without asking, so it is refused — which is
  also why the UI never needs a CORS grant.
* the body is read with a ceiling, so a page cannot push an unbounded payload
  into a local process.

Two more rules keep this adapter as strict as the protocol behind it: a request
that cannot be parsed still comes back as a ``problem`` message, so a client
never has to tell "bad request" from "backend broken" by reading a bare status
code; and every refusal names the rule it enforced.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from collections.abc import AsyncIterable
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from importlib import import_module
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.sse import format_sse_event


ui = import_module("frontend.ui-protocol")

PROBLEM_SCHEMA = "urn:lianghua:ui:problem:v1"
LOOPBACK = {"127.0.0.1", "localhost", "::1"}
MEDIA_TYPE = "application/json"
BODY_LIMIT = 1 << 20          # one megabyte; a UiRequest is a few kilobytes
BUDGET = 20.0                 # seconds a UI operation may hold the caller
# The command line is not a page. A full-market replay over three intervals is
# minutes of work, and cutting the caller off at the page budget answered 504
# while the replay kept running: the trial never reached the archive, and each
# retry stacked another replay on the same store until memory ran out. A person
# at a terminal is the one waiting, so their request is not on a clock.
COMMAND_BUDGET = None         # no deadline for operations a local command asks for
TITLE = "协议请求未完成"

# A control console shows a handful of facts that change at human speed. One
# second is fast enough to watch a job start, and slow enough that a stream of
# ~300-byte documents costs nothing. The stream is read-only; commands still go
# through the ordinary request/response path with its write guards. Every tick
# carries its own timestamp, so "updated N seconds ago" stays honest without a
# second clock in the browser.
CONSOLE_TICK = 1.0
CONSOLE_OPERATION = "system.console"
CONSOLE_SCHEMA = f"urn:lianghua:ui:input:{CONSOLE_OPERATION}:v1"


def _problem(detail: str, code: str = "invalid_request", retryable: bool = False) -> dict:
    """Build the same envelope the protocol returns, so clients parse one shape."""

    problem = ui.UiProblem(
        type="urn:lianghua:problem:protocol",
        code=code, title=TITLE, detail=detail[:400],
        retryable=retryable, extensions={},
    )
    message = ui.UiMessage(
        message_id=uuid4().hex, kind="problem", type=problem.type,
        schema=PROBLEM_SCHEMA, data=problem.to_dict(), correlation_id=None,
        presentation=ui.Presentation(title=TITLE, role="problem"),
        extensions={"lianghua:code": code},
    )
    return message.to_dict()


def _reject(status: int, detail: str, code: str = "invalid_request",
            retryable: bool = False) -> JSONResponse:
    return JSONResponse(status_code=status, content=[_problem(detail, code, retryable)])


def _guard(request: Request) -> JSONResponse | None:
    """The same two checks every loopback entry point has to pass.

    An ``EventSource`` is a GET, so it gets no preflight either. Sharing the
    rule with the POST path keeps a stream from becoming the one door that
    skips the boundary.
    """
    host = request.headers.get("host", "")
    if not host:
        return _reject(403, "transport requires a loopback Host header")
    if not _loopback(host):
        return _reject(403, f"transport serves loopback hosts only: {host}")
    origin = request.headers.get("origin", "")
    if origin and not _origin_ok(origin):
        return _reject(403, f"transport serves loopback origins only: {origin}")
    return None


def _host_name(value: str) -> str:
    """Reduce a Host or authoring value to its bare host name."""

    value = value.strip().lower()
    if value.startswith('[') and ']' in value:
        return value[1:value.index(']')]          # [::1]:8000 -> ::1
    if value.count(':') == 1:
        return value.rsplit(':', 1)[0]            # 127.0.0.1:8000 -> 127.0.0.1
    return value                                  # bare ::1


def _loopback(host: str) -> bool:
    return _host_name(host) in LOOPBACK


def _media_type(raw: str) -> str:
    return raw.split(';', 1)[0].strip().lower()


def _origin_ok(raw: str) -> bool:
    """A present Origin must come from the loopback interface."""

    if raw.strip().lower() == 'null':
        return False                              # sandboxed frame / file://
    try:
        url = urlsplit(raw.strip())
    except ValueError:
        return False
    if url.scheme not in {'http', 'https'} or url.hostname is None:
        return False
    return url.hostname.lower() in LOOPBACK


async def _body(request: Request, limit: int) -> bytes:
    """Read the body, refusing to buffer more than ``limit`` bytes.

    The declared length is a hint, not a promise, so the counting happens while
    reading rather than in a header check that a client can lie about.
    """

    chunks: list[bytes] = []
    total = 0
    async for chunk in request.stream():
        total += len(chunk)
        if total > limit:
            raise _TooLarge(total)
        chunks.append(chunk)
    return b''.join(chunks)


class _TooLarge(Exception):
    pass


def create_app(backend: ui.BackendPort) -> FastAPI:
    @asynccontextmanager
    async def lifespan(_app):
        try:
            backend.start()
            yield
        finally:
            backend.close()

    app = FastAPI(title="Lianghua Protocol Transport", lifespan=lifespan)
    started_at = datetime.now(timezone.utc).isoformat()

    @app.get("/healthz")
    async def healthz(request: Request):
        """Who this process is, so a launcher never has to guess.

        A TCP accept on the port proves that something is listening, nothing
        more: a backend whose supervisor died keeps its socket until it is
        reaped, and a launcher that trusts the accept adopts a corpse and
        reports "复用现有进程" while every request fails behind it.  Liveness,
        readiness and ownership are three different answers, and this is the
        one only the process itself can give.

        Answering at all is readiness: uvicorn does not accept a connection
        until the lifespan above has started the backend, so a 200 here means
        the catalog is open and the protocol is mounted.  ``catalog`` is the
        identity — a second checkout serving the same port names a different
        file.  ``started_by`` is the supervisor that launched it, because
        "由临时会话启动" is a fact a person needs to see.
        """
        refusal = _guard(request)
        if refusal is not None:
            return refusal
        return {
            "service": "lianghua-backend",
            "pid": os.getpid(),
            "started_at": started_at,
            "catalog": str(Path.cwd() / "data" / "catalog.duckdb"),
            "started_by": os.environ.get("LIANGHUA_STARTED_BY", "unknown"),
        }

    @app.get("/api/console/stream")
    async def console_stream(request: Request):
        refusal = _guard(request)
        if refusal is not None:
            return refusal

        async def read_state():
            return await _system_state(backend)

        # FastAPI's `response_class=EventSourceResponse` only encodes handlers
        # that are generators, and a generator cannot return the 403 a rejected
        # stream needs. An explicit streaming response keeps the guard intact
        # and leaves the wire format to FastAPI's own SSE encoder.
        return StreamingResponse(
            console_events(read_state), media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    @app.post("/api/protocol")
    async def exchange(request: Request):
        refusal = _guard(request)
        if refusal is not None:
            return refusal
        declared = _media_type(request.headers.get("content-type", ""))
        if declared != MEDIA_TYPE:
            # Refusing this is what keeps the browser from sending the request
            # at all: only a preflighted request may carry application/json.
            return _reject(415, f"request body must be declared {MEDIA_TYPE}, not {declared or 'nothing'}")
        try:
            raw = await _body(request, BODY_LIMIT)
        except _TooLarge:
            return _reject(413, f"request body exceeds {BODY_LIMIT} bytes")
        try:
            value = json.loads(raw)
        except Exception:
            return _reject(400, "request body must be JSON")
        try:
            message = ui.parse_wire("UiRequest", value)
        except Exception as error:
            return _reject(400, f"request is not a UiRequest: {error}")
        try:
            messages = await _run(backend, message)
        except _OverBudget as error:
            return _reject(504, f"{error.operation} exceeded the {BUDGET:.0f}s budget",
                           code="timeout", retryable=True)
        return [item.to_dict() for item in messages]

    return app


async def console_events(read_state, tick: float = CONSOLE_TICK) -> AsyncIterable[bytes]:
    """Send the current snapshot first, then forward newly published states."""
    sent_at = None
    while True:
        try:
            state = await read_state()
            if state['at'] != sent_at:
                sent_at = state['at']
                yield format_sse_event(
                    data_str=json.dumps(state, ensure_ascii=False, separators=(',', ':')),
                    event="console", id=str(int(sent_at * 1000)),
                )
            else:
                yield format_sse_event(comment="keep-alive")
        except asyncio.CancelledError:
            raise
        except Exception as error:
            yield format_sse_event(
                data_str=json.dumps({"detail": str(error)[:200]}, ensure_ascii=False),
                event="error",
            )
        await asyncio.sleep(tick)


async def _system_state(backend: ui.BackendPort) -> dict:
    """Read the whole console through the same protocol path as any command."""
    request = ui.UiRequest(uuid4().hex, CONSOLE_OPERATION, CONSOLE_SCHEMA, {})
    for item in await backend.send(request):
        if item.kind == "resource":
            return item.data
    raise ValueError("system state did not return a resource")


async def _run(backend: ui.BackendPort, message):
    """Run one operation under a deadline. Command-line calls get none.

    The backend work happens in a thread, and a thread cannot be cancelled, so
    this bounds how long the *caller* waits rather than how long the work runs.
    That bound exists for the page: a browser that gave up while the query kept
    going would queue every later request behind it. A local command is the
    opposite case — its caller is the only one waiting, and by definition it
    asked for the long job. Bounding it there only loses the result.
    """
    budget = COMMAND_BUDGET if (message.operation.startswith("cli.") or message.operation == "collection.run") else BUDGET
    try:
        return await asyncio.wait_for(
            asyncio.to_thread(lambda: asyncio.run(backend.send(message))), budget)
    except TimeoutError:
        raise _OverBudget(message.operation) from None


class _OverBudget(Exception):
    def __init__(self, operation: str) -> None:
        super().__init__(operation)
        self.operation = operation


__all__ = ["create_app"]
