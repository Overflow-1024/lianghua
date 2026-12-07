"""Start the two services this checkout needs, and say what is actually true.

A port that accepts a connection proves one thing: something is listening.  It
does not prove that thing answers, and it does not prove it is *this* checkout's
process.  Both used to be assumed here -- one ``socket.create_connection`` was
enough to print "后端已启动，复用现有进程" -- so a backend whose supervisor had
died was adopted as healthy, and the first symptom was a stack trace from
somebody else's program.  Three questions are asked separately now, in order:

* **serving** -- does it answer as this service?  The backend has ``/healthz``;
  a vite dev server answers ``/@vite/client`` and serves this ``index.html``.
* **identity** -- is it this checkout?  The catalog path in the health answer is
  the proof; another checkout on the same port is a different fleet.
* **ownership** -- did this launcher start it?  Only then does it stop it.

What is left is supervision the platform does not provide: launchd's
``KeepAlive`` restarts on *exit* and cannot see a process that is alive but no
longer serving (and cannot even be bootstrapped in a non-GUI session), so the
serving predicate above is what ``--status`` reports and ``--stop`` acts on.
"""

import argparse
import http.client
import json
import os
from pathlib import Path
import re
import signal
import socket
import subprocess
import sys
import time
from typing import NamedTuple


CATALOG = Path("data") / "catalog.duckdb"
STEPS = 3

# Environment markers of a supervisor whose lifetime is a task, not a login.
# An agent sandbox sets these on every child it spawns; when the task ends the
# sandbox closes the file/exec credential the child inherited, and a server that
# was started there keeps its socket while losing the ability to open a file.
# That is a process that looks alive and answers with stack traces.
EPHEMERAL = ("CODEBUDDY_SANDBOX_BROKER_EXECUTION_ATTEMPT_ID", "SANDBOX_CENTER_UID")

FREE, SERVING, IMPOSTOR = "free", "serving", "impostor"


class Service(NamedTuple):
    name: str
    host: str
    port: int


BACKEND = Service("后端", "127.0.0.1", 8000)
FRONTEND = Service("前端", "127.0.0.1", 3000)


def say(step: int, message: str) -> None:
    print(f"[{step}/{STEPS}] {message}", flush=True)


def create_app():
    """Backend ASGI factory; used by launchd and by the local launcher."""
    from frontend.web import create_app as web_app
    from backend import build_backend

    return web_app(build_backend(Path.cwd()))


# -- the three questions ------------------------------------------------------

def port_open(host: str, port: int) -> bool:
    """Whether something already answers on this loopback endpoint."""
    try:
        with socket.create_connection((host, port), timeout=0.3):
            return True
    except OSError:
        return False


def http_get(host: str, port: int, path: str, timeout: float = 1.0):
    """``(status, body)`` from a loopback GET. ``(0, reason)`` if unreadable."""
    connection = http.client.HTTPConnection(host, port, timeout=timeout)
    try:
        connection.request("GET", path, headers={"Connection": "close"})
        response = connection.getresponse()
        return response.status, response.read(65536).decode("utf-8", "replace")
    except (OSError, http.client.HTTPException) as error:
        return 0, f"{type(error).__name__}: {error}"
    finally:
        connection.close()


def backend_serving(host: str, port: int, root: Path):
    """``(ok, evidence)``: is the thing on this port this checkout's backend?"""
    status, body = http_get(host, port, "/healthz")
    if status != 200:
        return False, f"/healthz 无有效响应（{status or body}）"
    try:
        value = json.loads(body)
    except ValueError:
        return False, "/healthz 返回的不是 JSON"
    if value.get("service") != "lianghua-backend":
        return False, f"是别的服务（{value.get('service')!r}）"
    expected = str((root / CATALOG).resolve())
    reported = value.get("catalog")
    if reported and Path(reported).resolve() != Path(expected):
        return False, f"是另一个 checkout 的后端（catalog={reported}）"
    return True, f"pid={value.get('pid')} 由{value.get('started_by', '未知')}启动"


def frontend_serving(host: str, port: int, root: Path):
    """``(ok, evidence)``: is the thing on this port a vite dev server of ours?"""
    status, body = http_get(host, port, "/@vite/client")
    if status != 200 or "createHotContext" not in body:
        return False, f"/@vite/client 不是 vite 开发服务器（{status or body}）"
    status, page = http_get(host, port, "/")
    if status != 200 or 'src="/src/main.tsx"' not in page:
        return False, "根页面不是这个项目（index.html 不匹配）"
    return True, "vite 开发服务器"


def probe(service: Service, ready, root: Path):
    """``(state, evidence)`` where state is free, serving or impostor."""
    if not port_open(service.host, service.port):
        return FREE, "端口空闲"
    ok, evidence = ready(service.host, service.port, root)
    return (SERVING if ok else IMPOSTOR), evidence


def owner(host: str, port: int):
    """``(pid, command)`` of the process listening on the port, when knowable."""
    try:
        result = subprocess.run(["lsof", "-nP", f"-iTCP:{port}", "-sTCP:LISTEN", "-t"],
                                capture_output=True, text=True, timeout=5)
    except (OSError, subprocess.SubprocessError):
        return None, ""
    pids = [line.strip() for line in result.stdout.splitlines() if line.strip().isdigit()]
    if not pids:
        return None, ""
    return pids[0], describe(pids[0])


def impostor_message(service: Service, evidence: str, pid, command: str) -> str:
    """Say what is on the port and how to take it back."""
    holder = f"PID {pid}{'：' + command if command else ''}" if pid else "占用者未知"
    return (f"{service.name}端口 {service.port} 被占用，但它不是可用的服务：{evidence}。\n"
            f"  占用进程：{holder}\n"
            f"  这不是启动失败，是端口上已经有一个别的东西。先停掉它再启动：\n"
            f"    uv run lianghua-dev --stop        （或 kill {pid or '<PID>'}）")


# -- starting ----------------------------------------------------------------

def wait_for_port(process, host: str, port: int, ready=None, timeout: float = 120) -> None:
    """Wait until the command is listening -- and, given ``ready``, answering.

    Listening is not serving: a server that accepts and then errors, or one that
    is still warming up, passes the socket test.  When ``ready`` is given, the
    port has to pass the serving predicate before the wait returns, so a caller
    cannot mistake "bound" for "usable".
    """
    deadline = time.monotonic() + timeout
    evidence = "尚未监听"
    while True:
        code = process.poll()
        if code is not None:
            raise RuntimeError(f"服务启动失败，退出码 {code}。")
        if port_open(host, port):
            if ready is None:
                return
            ok, evidence = ready(host, port, Path.cwd())
            if ok:
                return
        if time.monotonic() >= deadline:
            raise TimeoutError(f"等待 {host}:{port} 启动超时（最后状态：{evidence}）。")
        time.sleep(0.2)


def ensure(service: Service, command: list[str], cwd: Path,
           processes: list[subprocess.Popen], ready) -> bool:
    """Reuse this service if it is serving, otherwise start it and wait.

    Returns whether the command was started here.  A port that is occupied by
    something which fails the serving predicate is refused, never adopted: the
    launcher cannot manage what it did not start, and pretending otherwise is
    what made a dead backend look healthy.
    """
    state, evidence = probe(service, ready, cwd)
    if state == SERVING:
        print(f"    {service.name} {service.port} 已在服务中（{evidence}），复用。", flush=True)
        return False
    if state == IMPOSTOR:
        pid, command_line = owner(service.host, service.port)
        raise RuntimeError(impostor_message(service, evidence, pid, command_line))
    process = subprocess.Popen(command, cwd=cwd, start_new_session=True,
                               env={**os.environ, "LIANGHUA_STARTED_BY": started_by()})
    processes.append(process)
    wait_for_port(process, service.host, service.port, ready)
    return True


def started_by() -> str:
    """The label a child reports back as ``started_by`` in ``/healthz``."""
    return "临时会话" if ephemeral_markers() else "终端"


def ephemeral_markers(environ=None) -> list[str]:
    """The markers found in ``environ`` that make this a task-scoped supervisor."""
    environ = os.environ if environ is None else environ
    return [key for key in EPHEMERAL if environ.get(key)]


# -- diagnostics and lifecycle ------------------------------------------------

def describe(pid: str) -> str:
    """A short command line for a pid, so a refusal says what to close."""
    if not pid or pid == "?":
        return ""
    try:
        result = subprocess.run(["ps", "-p", pid, "-o", "command="],
                                capture_output=True, text=True, timeout=5)
    except (OSError, subprocess.SubprocessError):
        return ""
    return " ".join(result.stdout.split())[:100]


LABELS = {FREE: "空闲", SERVING: "服务中", IMPOSTOR: "假死/非本服务"}


def _width(text: str) -> int:
    """Display width, because a Chinese label is two columns."""
    return sum(2 if ord(character) > 0x2E80 else 1 for character in text)


def _pad(text: str, width: int) -> str:
    return text + " " * max(0, width - _width(text))


def status(root: Path) -> int:
    """Report both endpoints: port, pid, state, and the evidence for it.

    This is the command whose absence let a dead backend pass for a live one:
    the launcher printed "复用现有进程" from a socket accept, and nothing else
    could tell a person that the process behind the port could no longer open a
    file.
    """
    rows = []
    for service, ready in ((BACKEND, backend_serving), (FRONTEND, frontend_serving)):
        state, evidence = probe(service, ready, root)
        pid, command = owner(service.host, service.port) if state != FREE else ("", "")
        rows.append((service.name, str(service.port), pid or "-",
                     LABELS[state], evidence, command))
    headers = ("服务", "端口", "PID", "状态", "证据", "命令")
    widths = [max(_width(row[index]) for row in (*rows, headers)) for index in range(6)]
    print("  ".join(_pad(headers[index], widths[index]) for index in range(6)).rstrip())
    for row in rows:
        print("  ".join(_pad(row[index], widths[index]) for index in range(6)).rstrip())
    impostors = [row for row in rows if row[3] == LABELS[IMPOSTOR]]
    idle = [row for row in rows if row[3] == LABELS[FREE]]
    if not impostors and not idle:
        return 0
    # 假死和空闲是两件事，分开说：一个要清掉，一个只是没启动。
    if impostors:
        print(f"\n有端口被占着，但那不是我们的服务，也已经不能工作："
              f"{', '.join(row[0] for row in impostors)}。"
              "\n  uv run lianghua-dev --stop    清掉它。", file=sys.stderr)
    if idle:
        print(f"\n未运行：{', '.join(row[0] for row in idle)}。", file=sys.stderr)
    print("  uv run lianghua-dev    启动。", file=sys.stderr)
    return 1


def wait_for_exit(pid: str, timeout: float = 20) -> bool:
    """Wait until the process is gone. A closed socket is not an exit.

    The backend releases the catalog lock when the interpreter exits, not when
    it stops listening, so a stop that only waits for the port would let the
    next start fail on a busy database for a few seconds and look like a leak.
    """
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            os.kill(int(pid), 0)
        except (OSError, ValueError):
            return True
        time.sleep(0.2)
    return False


def stop(root: Path, out=print) -> int:
    """Stop whatever serves these two ports, gracefully, and prove it stopped.

    Owning a port is not owning a process, so this asks the port who is there,
    sends SIGTERM (never SIGKILL first: the backend has a catalog to checkpoint),
    and waits for the socket to close.
    """
    stopped = 0
    for service, ready in ((BACKEND, backend_serving), (FRONTEND, frontend_serving)):
        state, evidence = probe(service, ready, root)
        if state == FREE:
            out(f"{service.name} {service.port}：已经是空闲的。")
            continue
        pid, command = owner(service.host, service.port)
        if not pid:
            out(f"{service.name} {service.port}：端口被占用，但查不到 PID（{evidence}），需要手工处理。")
            continue
        if int(pid) == os.getpid():
            out(f"{service.name} {service.port}：占用者就是本进程，跳过。")
            continue
        out(f"{service.name} {service.port}：向 PID {pid} 发送 SIGTERM（{evidence}）。")
        try:
            os.kill(int(pid), signal.SIGTERM)
        except OSError as error:
            out(f"  无法停止：{error}")
            continue
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline and port_open(service.host, service.port):
            time.sleep(0.2)
        if port_open(service.host, service.port):
            out(f"  15 秒内没有退出，发送 SIGKILL。")
            try:
                os.kill(int(pid), signal.SIGKILL)
            except OSError:
                pass
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and port_open(service.host, service.port):
                time.sleep(0.2)
        if port_open(service.host, service.port):
            out(f"  端口仍在监听，需要手工确认（PID {pid}）。")
        elif not wait_for_exit(pid):
            out(f"  端口已释放，但 PID {pid} 仍在退出，稍等再启动。")
        else:
            out(f"  已停止，端口 {service.port} 释放，进程已退出。")
            stopped += 1
    return 0


# -- the catalog -------------------------------------------------------------

def catalog_holder(path: Path) -> str | None:
    """The pid holding the catalog lock, or ``None`` when the file is free.

    Opening the file read-only is the probe because it is the same path the
    backend takes: a writer holds an exclusive lock, so a read-only attach
    fails with the same ``Conflicting lock`` error.  A missing file is free —
    the backend creates it.
    """
    if not path.exists():
        return None
    try:
        import duckdb
    except ImportError:
        return None
    try:
        duckdb.connect(str(path), read_only=True).close()
        return None
    except duckdb.Error as error:
        text = str(error)
        if "lock" not in text.lower():
            return None                 # not contention; let the backend report it
        match = re.search(r"PID (\d+)", text)
        return match.group(1) if match else "?"


def require_catalog(path: Path) -> None:
    """Refuse to start the backend while another process owns the catalog.

    DuckDB is embedded: a writer takes an exclusive lock and a second process
    cannot attach at all — not even read-only. Nothing else opens the file now
    that backtests and collections run inside the backend, so a busy catalog
    means a migration tool, and waiting for it would be waiting on a person.
    """
    pid = catalog_holder(path)
    if pid is None:
        return
    holder = describe(pid)
    raise RuntimeError(
        f"数据库被另一个进程占用（PID {pid}{'：' + holder if holder else ''}）。"
        " 它通常是一次性迁移工具，等它结束后再启动。")


# -- entry point -------------------------------------------------------------

def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="lianghua-dev")
    parser.add_argument("--status", action="store_true",
                        help="只报告两个端口的真实状态，不启动任何东西")
    parser.add_argument("--stop", action="store_true",
                        help="停止这两个端口上的服务（SIGTERM，等它退出）")
    parser.add_argument("--ephemeral-ok", action="store_true",
                        help="明知父进程是临时会话仍然启动（服务会随会话失效）")
    options = parser.parse_args(argv)

    root = Path.cwd()
    if options.status:
        return status(root)

    web = root / "frontend" / "web"
    if not (root / "pyproject.toml").is_file() or not (web / "package.json").is_file():
        print("请在 lianghua 项目根目录运行。", file=sys.stderr)
        return 1
    if options.stop:
        return stop(root)

    markers = ephemeral_markers()
    if markers and not options.ephemeral_ok:
        # The failure this prevents is not hypothetical: a backend started from
        # an agent task kept its socket after the task's credential expired, so
        # every later request failed inside a process that looked alive, and the
        # only visible symptom was vite's overlay. A long-lived server belongs
        # to a supervisor that outlives a task.
        print("拒绝在临时会话里启动常驻服务。\n"
              f"  检测到：{', '.join(markers)}\n"
              "  这样的父进程结束后，子进程会保留端口却失去读写文件的能力——看起来在跑，实际全是报错。\n"
              "  请在自己的终端里运行 uv run lianghua-dev；确实要临时验证就加 --ephemeral-ok。",
              file=sys.stderr)
        return 2

    processes = []
    backend_command = [sys.executable, "-m", "uvicorn", "dev:create_app",
                       "--factory", "--host", "127.0.0.1", "--port", "8000"]
    frontend_command = ["npm", "--prefix", str(web), "run", "dev", "--", "--strictPort"]

    def stop_signal(signum, frame):
        raise KeyboardInterrupt

    previous = signal.signal(signal.SIGTERM, stop_signal)
    try:
        state, evidence = probe(BACKEND, backend_serving, root)
        if state == FREE:
            # One writer, one backend: the catalog must be free before the
            # backend opens it, and the backend then keeps it for every task.
            require_catalog(root / CATALOG)
            say(1, "数据库已就绪。")
            say(2, "启动后端…")
            ensure(BACKEND, backend_command, root, processes, backend_serving)
            say(2, "后端已启动。")
        else:
            ensure(BACKEND, backend_command, root, processes, backend_serving)
            say(1, f"数据库已就绪（由正在服务的后端持有：{evidence}）。")
            say(2, "后端已在服务中，复用现有进程。")
        say(3, "启动前端…")
        started = ensure(FRONTEND, frontend_command, root, processes, frontend_serving)
        say(3, ("前端已启动：" if started else "前端已在服务中，复用：") + "http://127.0.0.1:3000/")
        if not processes:
            # Nothing was started here, so there is nothing to supervise and
            # nothing to stop on exit: holding the terminal open would only look
            # like this process owns services it never started.
            print("两个服务都已在服务中，本进程退出（不会停止它们）。", flush=True)
            return 0
        while True:
            for process in processes:
                code = process.poll()
                if code is not None:
                    # A supervised service that exits ends the launcher with the
                    # same status, the way any supervisor reports it. Saying so
                    # out loud matters: silence here looked like a hang.
                    print(f"有一个服务已退出（退出码 {code}），本进程随之结束。", flush=True)
                    return code
            time.sleep(0.2)
    except KeyboardInterrupt:
        return 0
    except (OSError, RuntimeError) as error:
        print(f"启动失败：{error}", file=sys.stderr)
        return 1
    finally:
        interrupt = signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        for process in processes:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGTERM)
        for process in processes:
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()
        signal.signal(signal.SIGINT, interrupt)
        signal.signal(signal.SIGTERM, previous)


if __name__ == "__main__":
    raise SystemExit(main())
