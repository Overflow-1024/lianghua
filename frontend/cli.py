"""命令行入口：参数 → 标准动作 → 共用交互核心 → 输出。"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
import time
from typing import Sequence
from uuid import uuid4

import importlib

protocol = importlib.import_module("frontend.ui-protocol")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="lianghua",
        description="可审计的 A 股研究与回测工具。",
        epilog="示例：lianghua --backtest config.json；lianghua --predict config.json --account account.json",
    )
    commands = parser.add_mutually_exclusive_group()
    commands.add_argument("--backtest", type=Path, help="直接读取一个 backtest JSON 配置")
    commands.add_argument("--predict", type=Path, help="按策略配置和实际账户生成交易计划")
    commands.add_argument("--paper", type=Path, help="按冻结配置推进一次模拟实盘并写入账本")
    commands.add_argument("--collect", metavar="MARKET:COMMAND", help="收集：沪深:[2003,2012]、latest、range、auto-on、auto-off、check、status")
    parser.add_argument("--account", type=Path, help="预测使用的实际账户 JSON")
    parser.add_argument("--refresh", action="store_true", help="重新获取并替换指定区间的已有记录")
    for name in ("data", "codes", "fields", "start", "end"):
        parser.add_argument("--" + name, help={
            "data": "注册的数据类型，多个用逗号分隔；all 表示全部",
            "codes": "证券代码，多个用逗号分隔；省略时使用市场证券目录",
            "fields": "字段，多个用逗号分隔", "start": "起始日期（含）",
            "end": "结束日期（含）",
        }[name])

    return parser


def to_action(args: argparse.Namespace):
    if args.collect is not None:
        values = {name: value for name in ("data", "codes", "fields", "start", "end")
                  if (value := getattr(args, name, None)) is not None}
        if args.refresh:
            values['refresh'] = True
        values['selector'] = args.collect
        operation = 'cli.collect'
    elif args.backtest is not None:
        values = {"config": str(args.backtest.resolve())}
        operation = "cli.backtest"
    elif args.predict is not None:
        values = {"config": str(args.predict.resolve()), "account": str(args.account.resolve())}
        operation = "cli.predict"
    else:
        raise ValueError('no command selected: pass --backtest, --predict or --collect')
    return protocol.UiAction("cli-1", "invoke", "cli", values, operation)


def _invoke(operation: str, values: dict, seq: list[int]):
    """One short protocol call. Paper trading never holds a request open for the
    whole replay: submit, poll, record are three cheap calls, so the service's
    per-request budget is never the thing that decides whether a day is recorded."""
    seq[0] += 1
    action = protocol.UiAction(f"paper-{seq[0]}", "invoke", "cli", values, operation)
    state = protocol.exchange(action)
    slot = state.targets["cli"]
    if slot.problems:
        raise OSError("；".join(f"{issue.code}: {issue.detail or issue.title}"
                                for issue in slot.problems))
    messages = [message.data for message in slot.messages]
    return messages[0] if len(messages) == 1 else messages


def latest_session(status) -> str | None:
    """The newest session the catalog holds, from the data page's summary."""
    try:
        span = status["总览"]["日线行情"]["区间"]
        return str(span).split("~")[-1].strip() or None
    except (KeyError, TypeError, AttributeError):
        return None


def run_paper(config_path: Path) -> int:
    """Settle saved orders through the latest priced close and prepare the next plan."""
    seq = [0]
    end = latest_session(_invoke("data.status", {}, seq))
    report = _invoke("paper.advance", {"config": str(config_path), "end": end}, seq)
    while (report.get("job") or {}).get("status") == "running":
        time.sleep(5)
        report = _invoke("paper.report", {}, seq)
    job = report.get("job") or {}
    if job.get("status") != "succeeded":
        raise RuntimeError(f"paper advance failed: {job.get('error') or job.get('status')}")
    print(json.dumps(report, ensure_ascii=False, allow_nan=False))
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    values = list(sys.argv[1:] if argv is None else argv)
    if not values:
        parser.print_help()
        return 0
    args = parser.parse_args(values)
    try:
        if args.paper is not None:
            return run_paper(args.paper.resolve())
        if (args.predict is None) != (args.account is None):
            parser.error('--predict and --account must be used together')
        if args.collect is None and any(getattr(args, name) is not None for name in ('data', 'codes', 'fields', 'start', 'end')):
            parser.error('collection arguments require --collect')
        state = protocol.exchange(to_action(args), on_state=print_state) if args.collect is not None else protocol.exchange(to_action(args))
        slot = state.targets["cli"]
        if slot.problems:
            print("；".join(
                f"{issue.code}: {issue.detail or issue.title}" for issue in slot.problems
            ), file=sys.stderr)
            return 2
        output = [message.data for message in slot.messages]
        print(json.dumps(output[0] if len(output) == 1 else output, ensure_ascii=False, allow_nan=False))
        return 2 if any(isinstance(value, dict) and value.get('status') == 'incomplete' for value in output) else 0
    except KeyboardInterrupt:
        return 130
    except (OSError, ValueError, TypeError, RuntimeError, TimeoutError) as exc:
        print(str(exc), file=sys.stderr)
        return 2


def print_state(state):
    slot = state.targets['cli']
    for message in slot.messages:
        print(json.dumps(message.data, ensure_ascii=False, allow_nan=False), flush=True)


if __name__ == "__main__":
    raise SystemExit(main())
