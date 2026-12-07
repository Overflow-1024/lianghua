"""Render the per-user launchd service configuration for this checkout."""

from pathlib import Path
import os
import plistlib
import shutil
import sys


def build(root: Path, paper: Path | None = None) -> bytes:
    root = root.resolve()
    python = root / '.venv' / 'bin' / 'python'
    if not python.is_file():
        raise ValueError('项目虚拟环境缺少 Python：' + str(python))
    if paper is not None:
        config = paper.resolve(strict=True)
        if not config.is_relative_to(root):
            raise ValueError("策略配置必须在项目内")
        node = shutil.which("node")
        if node is None:
            raise ValueError("实盘命令需要 Node.js")
        return plistlib.dumps({
            "Label": "org.lianghua.paper", "WorkingDirectory": str(root),
            "EnvironmentVariables": {"PATH": str(Path(node).parent) + os.pathsep + os.defpath},
            "ProgramArguments": [str(python.with_name("lianghua")), "--paper", str(config)],
            "StartCalendarInterval": [
                {"Hour": 9, "Minute": 31},
                {"Hour": 16, "Minute": 30},
                {"Hour": 20, "Minute": 30},
            ],
            "StandardErrorPath": str(root / "data" / "service.log"),
        })
    return plistlib.dumps({
        'Label': 'org.lianghua.backend',
        'ProgramArguments': [str(python), '-m', 'uvicorn', 'dev:create_app', '--factory',
                             '--host', '127.0.0.1', '--port', '8000'],
        'WorkingDirectory': str(root),
        'RunAtLoad': True,
        'KeepAlive': True,
        'ThrottleInterval': 10,
        # The backend reports this back from /healthz, so "who supervises this
        # port" is answerable without guessing from a socket.
        'EnvironmentVariables': {'LIANGHUA_STARTED_BY': 'launchd'},
        'StandardErrorPath': str(root / 'data' / 'service.log'),
    }, sort_keys=False)


if __name__ == '__main__':
    if len(sys.argv) not in (2, 3):
        raise SystemExit('用法：python tools/launchagent.py <输出路径> [实盘配置]')
    Path(sys.argv[1]).write_bytes(build(Path(__file__).resolve().parent.parent,
                                            Path(sys.argv[2]) if len(sys.argv) == 3 else None))
