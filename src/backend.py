"""Compose modules and route structured requests."""
from __future__ import annotations

import json
import re
import threading
import time
from collections.abc import Mapping
from core import paper
from dataclasses import dataclass, field, replace
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from functools import partial
from importlib import import_module
from inspect import getattr_static, signature
from market import build_data
from pathlib import Path
from protocol import (
    AccountSnapshot,
    BacktestError,
    BacktestRequest,
    BacktestResponse,
    DataError,
    DataPort,
    DataQuery,
    JsonObject,
    JsonValue,
    PROBLEM_SCHEMA,
    PortKind,
    SearchSpec,
    _config_value,
    _decode_backtest_config,
    _identity,
    _json_value,
    _text,
    normalize_security_id,
    parse_backtest_request,
    parse_identity,
    required_fields,
    Filter,
    IDENTITY_LIMIT,
    TableDef,
    TableQuery,
    TableWrite,
    SQLQuery,
)
from typing import Any, Literal, Protocol as TypingProtocol
from uuid import uuid4

@dataclass(frozen=True)
class OperationSpec:
    name: str
    mode: Literal["read", "write"]
    input_schema: str
    output_schema: str
    kind: str
    port: PortKind


@dataclass(frozen=True)
class PortResult:
    """模块端口返回的协议中立结果。

    ``presentation`` / ``links`` / ``extensions`` 是可选的语义层信息，
    端口不提供时由协议入口根据返回数据自动补全。
    """

    kind: str
    type: str
    schema: str
    data: JsonValue
    presentation: Any | None = None
    links: tuple[Any, ...] = ()
    extensions: Mapping[str, JsonValue] = field(default_factory=dict)


class ModulePort(TypingProtocol):
    def handle(self, operation: str, data: JsonValue) -> PortResult | JsonValue: ...


@dataclass(frozen=True)
class Modules:
    """协议需要的模块端口。端口实现由运行时装配。"""

    backtests: ModulePort
    research: ModulePort
    sources: ModulePort
    data: ModulePort
    commands: ModulePort
    radar: ModulePort | None = None

    def port(self, name: PortKind) -> ModulePort:
        return getattr(self, name)


_OPERATIONS: tuple[OperationSpec, ...] = (
    OperationSpec("backtest.strategies", "read", "strategies", "strategies", "collection", "backtests"),
    OperationSpec("backtest.prepare", "read", "preflight", "preflight", "document", "backtests"),
    OperationSpec("backtest.run", "write", "backtest", "backtest-result", "resource", "backtests"),
    OperationSpec("backtest.submit", "write", "backtest-job", "backtest-job", "operation", "backtests"),
    OperationSpec("backtest.job", "read", "backtest-job", "backtest-job", "resource", "backtests"),
    OperationSpec("cli.backtest", "write", "cli-backtest", "cli-backtest", "operation", "commands"),
    OperationSpec("cli.predict", "read", "cli-predict", "cli-predict", "resource", "commands"),
    OperationSpec("service.info", "read", "service-info", "service-info", "resource", "commands"),
    OperationSpec("paper.report", "read", "paper-report", "paper-report", "resource", "commands"),
    OperationSpec("paper.advance", "write", "paper-advance", "paper-advance", "operation", "commands"),
    OperationSpec("collection.describe", "read", "collection-describe", "collection-describe", "document", "sources"),
    OperationSpec("collection.inspect", "read", "collection-inspect", "collection-inspect", "document", "sources"),
    OperationSpec("collection.run", "write", "collection-run", "collection-run", "operation", "sources"),
    OperationSpec("research.runs", "read", "runs", "runs", "collection", "research"),
    OperationSpec("research.run", "read", "run", "run", "resource", "research"),
    OperationSpec("research.benchmarks", "read", "benchmarks", "benchmarks", "collection", "research"),
    OperationSpec("research.benchmark", "read", "benchmark", "benchmark", "resource", "research"),
    OperationSpec("data.research_inputs", "read", "research-inputs", "research-inputs", "document", "data"),
    OperationSpec("collection.sources", "read", "sources", "sources", "collection", "sources"),
    OperationSpec("collection.sync", "write", "sync", "sync", "operation", "sources"),
    OperationSpec("collection.schedule", "write", "schedule", "schedule", "operation", "sources"),
    OperationSpec("collection.job", "read", "job", "job", "resource", "sources"),
    OperationSpec("collection.snapshot", "read", "snapshot", "snapshot", "resource", "sources"),
    OperationSpec("collection.evidence", "read", "evidence", "evidence", "collection", "sources"),
    OperationSpec("data.status", "read", "data-status", "data-status", "resource", "data"),
    OperationSpec("data.search", "read", "data-search", "data-search", "collection", "data"),
    OperationSpec("data.bars", "read", "kline", "kline", "series", "data"),
    OperationSpec("radar.scan", "read", "radar-scan", "radar-scan", "collection", "radar"),
    OperationSpec("radar.flow", "read", "radar-flow", "radar-flow", "collection", "radar"),
    OperationSpec("radar.intraday", "read", "radar-intraday", "radar-intraday", "collection", "radar"),
    OperationSpec("radar.daily", "read", "radar-daily", "radar-daily", "collection", "radar"),
    OperationSpec("radar.vix", "read", "radar-vix", "radar-vix", "collection", "radar"),
    OperationSpec("collection.start", "write", "start-fetch", "fetch-job", "operation", "sources"),
    OperationSpec("collection.current", "read", "fetch-job", "fetch-job", "resource", "sources"),
    OperationSpec("collection.stop", "write", "stop-fetch", "stop-fetch", "operation", "sources"),
    OperationSpec("collection.automatic", "read", "continuous-fetch", "continuous-fetch", "resource", "sources"),
    OperationSpec("collection.console", "read", "console-state", "console-state", "resource", "sources"),
    OperationSpec("system.console", "read", "system-state", "system-state", "resource", "commands"),
    OperationSpec("collection.set_automatic", "write", "set-continuous-fetch", "continuous-fetch", "operation", "sources"),
    OperationSpec("collection.merge", "write", "start-merge", "merge-job", "operation", "sources"),
    OperationSpec("collection.merge_job", "read", "merge-job", "merge-job", "resource", "sources"),
    OperationSpec("data.check", "read", "doctor", "doctor", "document", "data"),
    OperationSpec("collection.repair", "write", "doctor-fix", "doctor-fix", "operation", "sources"),
    OperationSpec("collection.repair_job", "read", "doctor-job", "doctor-job", "resource", "sources"),
)


_DIRECTORY = {item.name: item for item in _OPERATIONS}


_TITLES: dict[str, str] = {
    "strategies": "策略目录", "preflight": "回测预检", "backtest-result": "回测结果",
    "backtest-job": "回测任务",
    "cli-backtest": "配置文件回测", "cli-predict": "下一交易日预测", "service-info": "服务信息",
    "paper-report": "模拟实盘",
    "collection-describe": "来源说明", "collection-inspect": "来源抽查", "collection-run": "采集命令",
    "runs": "回测存档", "run": "回测详情", "benchmarks": "基准指数目录", "benchmark": "基准序列",
    "research-inputs": "研究数据集", "sources": "数据源", "data-status": "数据状态",
    "data-search": "证券检索", "kline": "行情序列", "doctor": "完整性检查",
    "continuous-fetch": "自动续采", "console-state": "中控台状态", "system-state": "系统总览", "fetch-job": "采集任务", "snapshot": "来源快照",
    "evidence": "采集证据", "job": "采集任务", "merge-job": "合并任务", "doctor-job": "修复队列",
}

_LABELS: dict[str, str] = {
    "id": "标识", "name": "名称", "code": "代码", "status": "状态", "root": "项目位置",
    "enabled": "已启用", "running": "运行中", "done": "已完成", "total": "总数", "rows": "新增行",
    "records": "记录数", "error": "异常", "start": "起始日期", "end": "截止日期",
    "market": "市场", "source_id": "数据源", "provider": "来源", "currency": "币种",
    "interval_seconds": "调度间隔（秒）", "next_run_at": "下次运行", "last_run_at": "上次运行",
    "latest_data_date": "最新行情日期", "tracked_stock_count": "跟踪证券数",
    "median_stock_date": "行情日期中位数", "latest_data_stock_count": "最新行情证券数",
    "collected_at": "采集时间", "data_as_of": "数据截至", "total_return": "累计收益",
    "max_drawdown": "最大回撤", "sharpe": "夏普比率", "observations": "观测数",
    "offset": "起点", "limit": "条数", "dry_run": "试运行", "ready": "预检通过",
    "issues": "问题项", "frequency": "频率", "defaults": "默认参数", "datasets": "数据集",
    "items": "条目", "points": "观测点", "reviews": "审核", "volume": "成交量",
    "close": "收盘价", "open": "开盘价", "high": "最高价", "low": "最低价",
    "price": "价格", "equity": "权益", "amount": "金额", "shares": "数量",
    "trade_date": "成交日期", "date": "日期", "at": "时间",
}

_CODE_KEYS = frozenset({"代码", "code", "symbol", "ts_code", "security", "security_id"})
_NAME_KEYS = frozenset({"名称", "name", "code_name", "provider", "strategy_name", "market", "frequency", "currency", "description"})
_PRICE_KEYS = frozenset({"最新收盘", "close", "open", "high", "low", "price", "equity", "cash", "amount", "gross_amount", "final_equity", "initial_cash", "net_profit", "revenue", "eps", "total_mv", "float_mv", "commission", "stamp_duty", "transfer_fee"})
_QUANTITY_KEYS = frozenset({"volume", "shares", "rows", "records", "count", "total", "done", "observations", "trades_total", "limit", "offset", "tracked_stock_count", "latest_data_stock_count", "history_bars"})
_DATE_KEYS = frozenset({"date", "at", "start", "end", "ipodate", "outdate", "report_date", "notice_date", "update_date", "available_at", "collected_at", "data_as_of", "next_run_at", "last_run_at", "trade_date", "latest_data_date", "median_stock_date", "行情日期", "首日", "末日"})
_RATIO_KEYS = frozenset({"total_return", "return", "returns", "max_drawdown", "roe", "debt_ratio", "turn", "win_rate", "accuracy"})
_NUMBER_KEYS = frozenset({"pctchg", "pettm", "pbmrq", "psttm", "pcfncfttm", "sharpe", "ratio", "precision"})
_STATUS_KEYS = frozenset({"status", "state", "enabled", "running", "default", "tradestatus", "isst", "retryable", "available", "ready", "qualification", "side", "frequency", "mode"})
_ID_KEYS = frozenset({"id", "run_id", "request_id", "message_id", "correlation_id", "sha256", "file", "path", "root", "dataset_id", "source_id", "storage_id", "type", "schema", "module", "config_hash", "data_hash", "code_hash", "order_id", "trace", "evidence_ref", "manifest_file", "metrics_sha256", "source_hashes", "provenance", "raw_page", "adjustflag", "pool"})
_LIST_KEYS = ("items", "sources", "records", "rows", "points", "intervals", "datasets", "reviews", "trades", "strategies", "benchmarks", "runs", "equity", "days")


def _market_excludes_st(request: Mapping[str, Any]) -> bool:
    """Derive live/paper ST buy gate strictly from the run's market contract.

    Keeping compliance rules on ``market.filters`` (e.g. ``isST == 0``) ensures
    backtest and paper trading share one source of truth and never inspect
    opaque strategy ``params``.
    """
    market = request.get("market")
    if not isinstance(market, Mapping):
        return False
    for item in market.get("filters") or ():
        if not isinstance(item, Mapping) or str(item.get("field") or "") != "isST":
            continue
        op = str(item.get("op") or "").lower()
        try:
            num = float(item.get("value"))
        except (TypeError, ValueError):
            continue
        if (op in ("eq", "le") and num == 0.0) or (op in ("lt", "ne") and num == 1.0):
            return True
    return False


def _key(value: object) -> str:
    return str(value).strip().lower()


def _hint_for(key: object, value: JsonValue, path: str, order: int, ui: Any) -> Any:
    lower = _key(key)
    label = _LABELS.get(lower, str(key).replace("_", " "))
    role, fmt, unit, precision, visible = "text", "plain", None, None, True
    if lower in _ID_KEYS:
        role, fmt, visible = "identifier", "plain", False
    elif lower in _CODE_KEYS:
        role, fmt = "security", "code"
    elif lower in _NAME_KEYS:
        role, fmt = "text", "plain"
    elif lower in _PRICE_KEYS:
        role, fmt, unit, precision = "price", "currency", "CNY", 2
    elif lower in _QUANTITY_KEYS:
        role, fmt, precision = "quantity", "integer", 0
    elif lower in _DATE_KEYS:
        role, fmt = "date", "date"
    elif lower in _RATIO_KEYS:
        role, fmt, precision = "ratio", "percent", 2
    elif lower in _NUMBER_KEYS:
        role, fmt, precision = "number", "decimal", 3
        if lower == "pctchg":
            unit = "%"
    elif lower in _STATUS_KEYS:
        role, fmt = "status", "boolean" if isinstance(value, bool) else "plain"
    elif isinstance(value, bool):
        role, fmt = "status", "boolean"
    elif isinstance(value, (int, float)) and not isinstance(value, bool):
        role, fmt, precision = "number", "decimal", 2
    elif isinstance(value, str):
        role, fmt = "text", "plain"
    else:
        role, fmt = "json", "json"
    return ui.FieldHint(path=path, label=label, role=role, format=fmt,
                        unit=unit, precision=precision, order=order, visible=visible)


def _pointer(*parts: object) -> str:
    return "/" + "/".join(str(part).replace("~", "~0").replace("/", "~1") for part in parts)


def _collection(data: JsonValue) -> tuple[list[JsonValue], tuple[str, ...]]:
    if isinstance(data, list) and data:
        return data, ()
    if isinstance(data, Mapping):
        for key in _LIST_KEYS:
            value = data.get(key)
            if isinstance(value, list) and value:
                return value, (key,)
    return [], ()


def _field_hints(data: JsonValue, kind: str, ui: Any) -> tuple[Any, ...]:
    hints: list[Any] = []
    if kind == "series" and isinstance(data, Mapping):
        if isinstance(data.get("dates"), list):
            hints.append(ui.FieldHint(path="/dates", label="日期", role="date", format="date", order=1))
        if isinstance(data.get("candles"), list):
            hints.append(ui.FieldHint(path="/candles", label="K 线", role="series", format="ohlc", order=2))
        if isinstance(data.get("volumes"), list):
            hints.append(ui.FieldHint(path="/volumes", label="成交量", role="quantity", format="integer", precision=0, order=3))
        if hints:
            return tuple(hints)
    rows, prefix = _collection(data)
    if rows and isinstance(rows[0], Mapping):
        for index, (key, value) in enumerate(list(rows[0].items())[:12], 1):
            hints.append(_hint_for(key, value, _pointer(*prefix, 0, key), index, ui))
    elif isinstance(data, Mapping):
        for index, (key, value) in enumerate(list(data.items())[:12], 1):
            hints.append(_hint_for(key, value, _pointer(key), index, ui))
    elif isinstance(data, list) and data:
        hints.append(_hint_for("值", data[0], _pointer(0), 1, ui))
    return tuple(hints)


def _presentation(spec: OperationSpec, result: PortResult, ui: Any) -> Any:
    if isinstance(result.presentation, ui.Presentation):
        return result.presentation
    return ui.Presentation(
        title=_TITLES.get(spec.output_schema, spec.output_schema.replace("-", " ")),
        role=spec.output_schema,
        fields=_field_hints(result.data, result.kind, ui),
    )


def _extensions(spec: OperationSpec, result: PortResult, request_data: JsonValue) -> dict[str, JsonValue]:
    values: dict[str, JsonValue] = {
        "lianghua:operation": _json_value(spec.name),
        "lianghua:resource": _json_value(spec.output_schema),
    }
    if isinstance(request_data, Mapping):
        market = request_data.get("market")
        if isinstance(market, str) and market:
            values["lianghua:market"] = _json_value(market)
    for name, value in (result.extensions or {}).items():
        if isinstance(name, str) and (":" in name or name.startswith("x-")):
            values[name] = _json_value(value)
    return values


def _links(ui: Any, values: tuple[Any, ...]) -> tuple[Any, ...]:
    links: list[Any] = []
    for item in values:
        if isinstance(item, ui.UiLink):
            links.append(item)
        elif isinstance(item, Mapping) and "rel" in item and "href" in item:
            links.append(ui.UiLink(rel=str(item["rel"]), href=str(item["href"]), type=item.get("type")))
    return tuple(links)


def export_operations() -> dict[str, JsonObject]:
    """返回前端和文档可消费的唯一操作目录。"""

    return {
        item.name: {
            "mode": item.mode,
            "input_schema": f"urn:lianghua:ui:input:{item.name}:v1",
            "output_schema": f"urn:lianghua:ui:output:{item.name}:v1",
            "kind": item.kind,
            "port": item.port,
        }
        for item in _OPERATIONS
    }


class Benchmarks:
    def __init__(self, store, specs):
        self.store = store
        self.specs = {item["id"]: item for item in specs}
        if len(self.specs) != len(specs):
            raise ValueError("duplicate benchmark identity")

    def list(self):
        return list(self.specs.values())

    def _dataset(self, spec):
        dataset = spec.get('dataset_id')
        if not isinstance(dataset, str) or not dataset:
            raise ValueError('基准必须登记标准dataset_id')
        code = normalize_security_id(spec['code'])
        manifest = self.store.manifest(dataset)
        declared = (manifest.get('scope') or {}).get('symbols') or ()
        spellings = {str(symbol) for symbol in declared if normalize_security_id(str(symbol)) == code}
        if declared and not spellings:
            raise ValueError(f"基准 {spec['id']} 需要 {code} 的行情，"
                             f'数据集 {dataset} 未包含；先导入该基准数据，或改用已导入的基准')
        return manifest, code, tuple(sorted(spellings | {code}))

    def _observations(self, spec):
        from math import isfinite
        from market import digest

        manifest, code, spellings = self._dataset(spec)
        reference = manifest['inputs']['bars']
        rows = self.store.table(reference, filters=(Filter('code', 'in', spellings),),
                                columns=('date', 'close'), order=('date',)).to_pylist()
        points = []
        for row in rows:
            if row['close'] is None:
                continue
            day, close = str(row['date']), float(row['close'])
            if not isfinite(close) or close <= 0:
                raise ValueError('基准收盘价必须为正数')
            if points and points[-1]['at'] == day:
                raise ValueError('基准收盘日期重复')
            points.append({'at': day, 'close': close})
        if not points:
            raise ValueError('基准标准行情在请求区间没有数据')
        return points, digest({'dataset': spec['dataset_id'], 'code': code,
                               'bars': reference, 'points': points})

    def _fx_spec(self, spec):
        rate = self.specs[spec['fx_id']]
        if rate['id'] == spec['id'] or rate.get('fx_id'):
            raise ValueError('benchmark FX must be a direct rate series')
        if (rate.get('base_currency') != spec.get('quote_currency')
                or rate.get('currency') != spec.get('currency')):
            raise ValueError('benchmark FX currency direction differs')
        return rate

    @staticmethod
    def _result(spec, start, end, points, hashes):
        from hashlib import sha256

        digest = (sha256(json.dumps(hashes, sort_keys=True).encode()).hexdigest()
                  if spec.get('fx_id') else hashes[spec['id']])
        return {**spec, 'snapshot_id': digest, 'source_hashes': hashes,
                'collected_at': None, 'start': start, 'end': end, 'points': points}

    def _chart(self, spec):
        from bisect import bisect_right
        from datetime import time
        from zoneinfo import ZoneInfo

        # A chart reads recorded closes. Replaying an account uses a trading
        # calendar and requires a following session for its last day.
        points, digest = self._observations(spec)
        hashes = {spec['id']: digest}
        if spec.get('alignment') not in (None, 'previous_close'):
            raise ValueError('unsupported benchmark date alignment')
        if spec.get('alignment') == 'previous_close':
            points = [{**point, 'observed_at': point['at']} for point in points]
        if spec.get('fx_id'):
            rate = self._fx_spec(spec)
            rates, rate_digest = self._observations(rate)
            hashes[rate['id']] = rate_digest
            zone = ZoneInfo(spec['timezone'])
            rate_zone = ZoneInfo(rate['timezone'])
            close = time.fromisoformat(spec['session_close'])
            rate_close = time.fromisoformat(rate['session_close'])
            stamps = [datetime.combine(date.fromisoformat(point['at']), rate_close, rate_zone)
                      for point in rates]
            converted = []
            for point in points:
                stamp = datetime.combine(date.fromisoformat(point['at']), close, zone)
                if stamp.astimezone(rate_zone).date().isoformat() > rates[-1]['at']:
                    break
                index = bisect_right(stamps, stamp) - 1
                if index >= 0:
                    row = rates[index]
                    converted.append({**point, 'close': point['close'] * row['close'],
                                      'observed_at': point['at'], 'fx_observed_at': row['at']})
            if not converted:
                raise ValueError('基准和汇率没有重叠的观测日期')
            points = converted
        return self._result(spec, points[0]['at'], points[-1]['at'], points, hashes)

    def series(self, identity, start, end, *, dates=None):
        from math import isfinite
        if identity not in self.specs:
            raise KeyError(identity)
        spec = self.specs[identity]
        if start is None and end is None and dates is None:
            with self.store.transaction(readonly=True):
                return self._chart(spec)
        dataset_id = spec.get("dataset_id")
        if isinstance(dataset_id, str) and dataset_id:
            from bisect import bisect_right
            from datetime import datetime, time
            from zoneinfo import ZoneInfo
            _, requested_code, _ = self._dataset(spec)
            calendar = self.store.calendar(dataset_id)
            sessions = [date.fromisoformat(day) for day in calendar.get('sessions', ())]
            if len(sessions) < 2:
                raise ValueError('benchmark calendar is missing')
            # A comparison with one bound omitted still uses the replay calendar.
            aligned = spec.get('alignment') == 'previous_close'
            if start is None:
                start = (sessions[1] if aligned and len(sessions) > 2 else sessions[0]).isoformat()
            if end is None:
                end = sessions[-2].isoformat()
            if start > end:
                raise ValueError("起始日期不能晚于截止日期")
            first, last = date.fromisoformat(str(start)), date.fromisoformat(str(end))
            # 展示用的对比区间可能落在周末或超出快照末端；这里只对齐到已登记交易日，
            # 不放宽底层数据校验。请求末端越界时退回倒数第二个交易日（查询需要后续 session）。
            beyond = last > sessions[-1]
            def clamp(day):
                return sessions[max(0, bisect_right(sessions, day) - 1)]
            first, last = clamp(first), clamp(last)
            if beyond:
                last = min(last, sessions[-2])
            if first > last:
                raise ValueError("起始日期不能晚于截止日期")
            if spec.get('alignment') not in (None, 'previous_close'):
                raise ValueError('unsupported benchmark date alignment')
            observed = None
            if aligned:
                source_zone, target_zone = ZoneInfo(spec['timezone']), ZoneInfo(spec['comparison_timezone'])
                source_close, target_close = time.fromisoformat(spec['session_close']), time.fromisoformat(spec['comparison_close'])
                requested = tuple(dates) if dates is not None else tuple(
                    day.isoformat() for day in sessions if first <= day <= last)
                if not requested or tuple(sorted(set(requested))) != requested:
                    raise ValueError('benchmark comparison dates must be ordered and unique')
                if date.fromisoformat(requested[0]) < first or date.fromisoformat(requested[-1]) > last:
                    raise ValueError('benchmark dates exceed requested interval')
                stamps = [datetime.combine(day, source_close, source_zone) for day in sessions]
                observed = []
                for value in requested:
                    day = date.fromisoformat(value)
                    if not any(span['start'] <= value <= span['end'] for span in calendar['coverage']):
                        raise ValueError('benchmark calendar does not cover comparison date')
                    position = bisect_right(stamps, datetime.combine(day, target_close, target_zone)) - 1
                    if position < 0:
                        raise ValueError('benchmark has no completed close before comparison time')
                    observed.append(sessions[position].isoformat())
                first, last = date.fromisoformat(observed[0]), date.fromisoformat(observed[-1])
            result = self.store.query(DataQuery(
                dataset_id, first, last, ("close",), 1, "raw",
                symbols=(requested_code,), universe="dataset", purpose="compare"))
            points = []
            for record in result.records:
                values = record.frame.fields.get(requested_code)
                if not isinstance(values, Mapping) or values.get("close") is None:
                    continue
                value = float(values["close"])
                if not isfinite(value) or value <= 0:
                    raise ValueError("基准收盘价必须为正数")
                points.append({"at": record.trade_date.isoformat(), "close": value})
            if not points:
                raise ValueError("基准标准行情在请求区间没有数据")
            if aligned:
                by_day = {point['at']: point['close'] for point in points}
                if any(day not in by_day for day in observed):
                    raise ValueError('benchmark observed close is missing')
                points = [{'at': target, 'close': by_day[day], 'observed_at': day}
                          for target, day in zip(requested, observed)]
            elif dates is not None and tuple(item["at"] for item in points) != tuple(dates):
                raise ValueError("基准日期不全或顺序不一致")
            hashes = {identity: result.provenance.get('data_hash')}
            if spec.get('fx_id'):
                rate = self._fx_spec(spec)
                fx = self.series(rate['id'], start, end, dates=tuple(point['at'] for point in points))
                points = [{**point, 'close': point['close'] * rate['close'],
                           'fx_observed_at': rate.get('observed_at', rate['at'])}
                          for point, rate in zip(points, fx['points'])]
                hashes.update(fx['source_hashes'])
            return self._result(spec, start, end, points, hashes)
        raise ValueError('基准必须登记标准dataset_id')


# The research kernel wrote one directory per attempt before runs were recorded
# through the lake: `manifest.json`, `metrics.json`, `result.json`, `trace.json`.
# Those directories are not imported and not converted. The documents are the
# schema, and DuckDB reads them where they lie, which is why 1039 attempts that
# no table ever described can appear in a list without a loader running first.
#
# Two documents are small enough to read by the thousand (manifest and metrics
# give every header field), and `result.json` is not: it reaches 485 MB, and one
# JSON object is one row, so selecting any column from it means deserialising
# the whole object. The list therefore never touches it. The run a reader opens
# is read whole, alone, by the name in the address.
LEGACY_DIR = 'result'
LEGACY_MANIFEST_LIMIT = 1 << 25
LEGACY_METRICS_LIMIT = 1 << 20
LEGACY_METRICS = ('annualized_volatility', 'cagr', 'final_equity', 'initial_equity',
                  'max_drawdown', 'observations', 'sharpe', 'total_return')
# What an index row needs from a manifest, and nothing else: the configuration is
# kept as a document so that one path is read out of it instead of a struct of
# five thousand hashes being built for every attempt in the list.
LEGACY_MANIFEST_COLUMNS = ("{'run_id':'VARCHAR','strategy_id':'VARCHAR','status':'VARCHAR',"
                           "'config_hash':'VARCHAR','data_hash':'VARCHAR','execution_hash':'VARCHAR',"
                           "'note':'VARCHAR','limitations':'VARCHAR[]','parameters':'JSON',"
                           "'effective_config':'JSON'}")
LEGACY_NOTE = '运行结果未经历史资格认定。'


class Research:
    tables = (
        TableDef('runs', {
            'run_id': 'VARCHAR', 'strategy_id': 'VARCHAR', 'dataset_id': 'VARCHAR',
            'status': 'VARCHAR', 'first_at': 'VARCHAR', 'last_at': 'VARCHAR',
            'steps': 'BIGINT', 'fills': 'BIGINT', 'final_cash': 'VARCHAR',
            'final_equity': 'VARCHAR', 'pending_orders': 'BIGINT',
            'manifest': 'JSON', 'metadata': 'JSON', 'trace_sections': 'JSON', 'result_fields': 'JSON', 'hashes': 'JSON',
        }, ('run_id',), storage='parquet'),
        TableDef('run_equity', {'run_id': 'VARCHAR', 'position': 'BIGINT',
                               'at': 'VARCHAR', 'equity': 'DOUBLE'}, ('run_id', 'position'),
                 storage='parquet'),
        TableDef('run_trades', {
            'run_id': 'VARCHAR', 'position': 'BIGINT', 'order_id': 'VARCHAR',
            'symbol': 'VARCHAR', 'trade_date': 'VARCHAR', 'side': 'VARCHAR',
            'status': 'VARCHAR', 'shares': 'BIGINT', 'price': 'DOUBLE',
            'gross_amount': 'DOUBLE', 'commission': 'DOUBLE', 'stamp_duty': 'DOUBLE',
            'transfer_fee': 'DOUBLE', 'reason': 'VARCHAR',
        }, ('run_id', 'position'), storage='parquet'),
        TableDef('run_positions', {'run_id': 'VARCHAR', 'symbol': 'VARCHAR',
                                  'shares': 'VARCHAR'}, ('run_id', 'symbol'),
                 storage='parquet'),
        TableDef('run_events', {'run_id': 'VARCHAR', 'section': 'VARCHAR',
                               'position': 'BIGINT', 'value': 'JSON'},
                 ('run_id', 'section', 'position'), storage='parquet'),
        TableDef('run_trials', {'run_id': 'VARCHAR', 'position': 'BIGINT',
                               'trial_id': 'VARCHAR', 'extra': 'JSON', 'removed': 'JSON'},
                 ('run_id', 'position'), storage='parquet'),
        TableDef('run_failures', {'run_id': 'VARCHAR', 'code': 'VARCHAR',
                                 'detail': 'VARCHAR', 'partial': 'JSON'}, ('run_id',)),
    )

    def __init__(self, data):
        self.data = data
        for table in self.tables:
            data.define(table)

    def rows(self, name, identity=None, *, order=()):
        filters = (Filter('run_id', 'eq', identity),) if identity is not None else ()
        rows = self.data.scan(TableQuery(name, filters, order=order)).table.to_pylist()
        definition = next(table for table in self.tables if table.name == name)
        for row in rows:
            for column, kind in definition.columns.items():
                if kind == 'JSON' and row[column] is not None:
                    row[column] = json.loads(row[column])
        return rows

    def write(self, name, rows):
        import pyarrow as pa
        definition = next(table for table in self.tables if table.name == name)
        if not rows:
            return
        encoded = [{column: json.dumps(row[column], ensure_ascii=False, sort_keys=True,
                                       separators=(',', ':'), allow_nan=False)
                    if kind == 'JSON' and row[column] is not None else row[column]
                    for column, kind in definition.columns.items()} for row in rows]
        self.data.write(TableWrite(name, pa.Table.from_pylist(encoded)))

    def _ids(self):
        return tuple(self.data.scan(TableQuery('runs', columns=('run_id',))).table.column('run_id').to_pylist())

    # -- the historical output directory ------------------------------------

    def _legacy(self):
        """The directory the research kernel wrote to before the lake, if any.

        Reading it is a capability of the store, not of the port: a protocol
        consumer can ask for runs, and runs are runs whichever document holds
        them, but only the store can be asked to open a file.
        """
        root = getattr(self.data, 'root', None)
        if root is None or not callable(getattr(self.data, 'scan_files', None)):
            return None
        folder = Path(root) / LEGACY_DIR
        return folder if folder.is_dir() else None

    def _legacy_headers(self):
        """Every attempt in the output directory, as the same header a lake run has.

        One scan, joined on the directory name. `manifest.json` is the only
        document carrying strategy, status and the provenance hashes, and
        `metrics.json` is the only one small enough to read a thousand times;
        `result.json` holds neither and is left alone here.

        The manifest schema is declared instead of inferred, for two reasons. A
        declared shape is what makes a key that an older document does not have
        an absent value rather than a query that fails for the whole directory,
        and it lets the reader extract by path — a field at a time — instead of
        building a struct out of every nested object, of which a manifest holds
        five thousand. Same documents, same answers, a tenth of the time.
        """
        folder = self._legacy()
        if folder is None:
            return []
        fields = ', '.join(f'{name} := {name}' for name in LEGACY_METRICS)
        rows = self.data.scan_files(
            f"""
            WITH manifest AS (
                SELECT regexp_extract(filename, '([^/]+)/manifest\\.json$', 1) AS id,
                       json_extract_string(effective_config, '$.module') AS module,
                       run_id, strategy_id, status, config_hash, data_hash, execution_hash,
                       note, limitations, parameters
                FROM read_json(?, columns={LEGACY_MANIFEST_COLUMNS},
                               maximum_object_size={LEGACY_MANIFEST_LIMIT})),
            metrics AS (
                SELECT regexp_extract(filename, '([^/]+)/metrics\\.json$', 1) AS id,
                       struct_pack({fields}) AS metrics
                FROM read_json(?, maximum_object_size={LEGACY_METRICS_LIMIT}))
            SELECT manifest.*, metrics.metrics FROM manifest JOIN metrics USING (id)
            ORDER BY manifest.id
            """,
            (str(folder / '*' / 'manifest.json'), str(folder / '*' / 'metrics.json'))).table.to_pylist()
        from strategy import canonical_strategy_id
        return [{
            "id": row['id'], "run_id": row['run_id'] or row['id'],
            # Older archives used a bare short name or left module empty while
            # keeping a full strategy_id. Publish one canonical identity so the
            # reader groups every spelling of a strategy under the same key.
            "strategy_id": canonical_strategy_id(row['module'], row['strategy_id']),
            "status": row['status'],
            "qualification": "unverified",
            "limitations": row['limitations'] or [LEGACY_NOTE],
            "metrics": row['metrics'] or {},
            # A directory has a path, not a lake reference, and the digest of a
            # document is read when someone opens that document: hashing a
            # thousand manifests to fill a column nobody sorts by is a scan
            # bought for nothing.
            "manifest_file": f"file:{LEGACY_DIR}/{row['id']}/manifest.json",
            "manifest_sha256": None, "metrics_sha256": None,
            "module": row['module'], "config_hash": row['config_hash'],
            "note": row['note'] or LEGACY_NOTE,
            # The parameters an attempt ran with, exactly as its document wrote
            # them: a key it declared without a value is still a key it declared.
            "parameters": json.loads(row['parameters']) if row['parameters'] else {},
            "code_hash": None, "data_hash": row['data_hash'],
            "execution_hash": row['execution_hash'],
        } for row in rows]

    def _legacy_documents(self, identity, names):
        """Read the named documents of one attempt, with the digest of each.

        The digest comes back from the same read that produced the text: an
        evidence list that names a file has to be about the bytes that were
        actually used, not about a second look at them.
        """
        folder = self._legacy() / identity
        rows = self.data.scan_files(
            """SELECT regexp_extract(filename, '([^/]+)$', 1) AS name,
                      sha256(content) AS digest, content
               FROM read_text(?)""",
            ([str(folder / name) for name in names],)).table.to_pylist()
        return ({row['name']: row['digest'] for row in rows},
                {row['name']: row['content'] for row in rows})

    def _legacy_detail(self, identity, offset, limit):
        """One attempt as a run detail, read from the documents it was saved as.

        The address is a name from a request, so it is parsed before it becomes
        a path: `parse_identity` is the single rule for what a run may be called,
        and a name that cannot be spelled in a directory is not in this directory
        either.
        """
        identity = parse_identity(identity, 'id')
        folder = self._legacy()
        if folder is None or not (folder / identity / 'manifest.json').is_file():
            raise KeyError(identity)
        names = ('manifest.json', 'metrics.json', 'result.json')
        digests, documents = self._legacy_documents(identity, names)
        manifest = json.loads(documents['manifest.json'])
        result = json.loads(documents['result.json'])
        effective = manifest.get('effective_config', {})
        trades = result.get('trades') or []
        points = result.get('equity') or []
        # The same rule the lake path applies: eight hundred points is what a
        # chart can show, and the last one is always among them.
        count = len(points)
        stride = max(1, (count + 799) // 800)
        kept = [point for index, point in enumerate(points) if index % stride == 0]
        if count and kept[-1] != points[-1]:
            kept.append(points[-1])
        from strategy import canonical_strategy_id
        return {
            "id": identity, "run_id": manifest.get('run_id', identity),
            "strategy_id": canonical_strategy_id(effective.get('module'),
                                                 manifest.get('strategy_id'),
                                                 result.get('strategy_id')),
            "status": manifest.get('status', 'succeeded'), "qualification": "unverified",
            "limitations": manifest.get('limitations') or [LEGACY_NOTE],
            "metrics": result.get('metrics') or {},
            "manifest_file": f"file:{LEGACY_DIR}/{identity}/manifest.json",
            "manifest_sha256": digests.get('manifest.json'),
            "metrics_sha256": digests.get('metrics.json'),
            "module": effective.get('module'), "config_hash": manifest.get('config_hash'),
            "note": manifest.get('note') or LEGACY_NOTE,
            "parameters": result.get('parameters') or manifest.get('parameters') or {},
            "code_hash": manifest.get('code_hash'), "data_hash": manifest.get('data_hash'),
            "execution_hash": manifest.get('execution_hash'),
            "source_hashes": manifest.get('source_hashes', {}),
            "effective_config": effective, "manifest": manifest,
            "trades": trades[offset:offset + limit], "trades_total": len(trades),
            "equity": kept, "equity_sampling": {"total": count, "stride": stride},
            "evidence": [{"file": f"file:{LEGACY_DIR}/{identity}/{name}", "sha256": digests[name]}
                         for name in names if name in digests],
            "offset": offset, "limit": limit,
        }

    def result(self, identity):
        rows = self.rows('runs', identity)
        if not rows:
            raise KeyError(identity)
        row = rows[0]
        value = dict(row['metadata'])
        value.update({key: row[key] for key in (
            'run_id', 'strategy_id', 'dataset_id', 'first_at', 'last_at', 'steps',
            'fills', 'final_cash', 'final_equity', 'pending_orders')})
        value['id'] = identity
        value['positions'] = {item['symbol']: item['shares'] for item in self.rows('run_positions', identity)}
        value['equity'] = [{key: item[key] for key in ('at', 'equity')}
                           for item in self.rows('run_equity', identity, order=('position',))]
        value['trades'] = [{key: item[key] for key in item if key not in {'run_id', 'position'}}
                           for item in self.rows('run_trades', identity, order=('position',))]
        value['trace'] = {section: [] for section in row['trace_sections']}
        for item in self.rows('run_events', identity, order=('section', 'position')):
            value['trace'][item['section']].append(item['value'])
        if 'search' in value:
            trials = []
            for item in self.rows('run_trials', identity, order=('position',)):
                trial = self.result(item['trial_id'])
                for key in item['removed']:
                    trial.pop(key, None)
                trial.update(item['extra'])
                trials.append(trial)
            value['search'] = {**value['search'], 'trials': trials}
        return {key: item for key, item in value.items() if key in row['result_fields']}

    def _summary(self, row):
        """One archived run as a row, without its result.

        A list of runs is a list of headers: equity, trades and events belong to
        the run a reader opens, not to the index of runs. Returning them here
        made one request assemble every stored result — tens of millions of
        rows for one screen.
        """

        from strategy import canonical_strategy_id
        manifest, metrics = row['manifest'], row['metadata']['metrics']
        effective = manifest.get("effective_config", {})
        return {
            "id": row['run_id'], "run_id": manifest["run_id"],
            "strategy_id": canonical_strategy_id(effective.get("module"),
                                                 manifest.get("strategy_id")),
            "status": manifest["status"],
            "qualification": "unverified", "limitations": manifest.get("limitations", []),
            "metrics": metrics, "manifest_file": f"lake:runs/{row['run_id']}",
            "manifest_sha256": row['hashes']['manifest'],
            "metrics_sha256": row['hashes']['metrics'],
            # `module` is what grouping needs; the rest of the configuration and
            # the per-source hashes stay with the run a reader opens. Shipping
            # them for every row cost hundreds of kilobytes per run.
            "module": effective.get("module"),
            "config_hash": manifest.get("config_hash"),
            "note": manifest.get("note", "运行结果未经历史资格认定。"),
            "parameters": manifest.get("parameters", {}),
            "code_hash": manifest.get("code_hash"), "data_hash": manifest.get("data_hash"),
            "execution_hash": manifest.get("execution_hash"),
        }

    def _read(self, identity, *, include_result=True):
        rows = self.rows('runs', identity)
        if not rows:
            raise KeyError(identity)
        row = rows[0]
        value = self._summary(row)
        manifest = row['manifest']
        value["source_hashes"] = manifest.get("source_hashes", {})
        value["effective_config"] = manifest.get("effective_config", {})
        value["result"] = self.result(identity) if include_result else None
        return value

    def list(self, *, limit: int = 200, offset: int = 0):
        if type(limit) is not int or type(offset) is not int or limit < 1 or offset < 0:
            raise ValueError('limit must be a positive integer and offset non-negative')
        # One scan, no query per run. The order is stated because `limit` and
        # `offset` are meaningless without one: an unordered scan may return the
        # same row on two pages and skip another entirely.
        rows = self.rows('runs', order=('run_id',))
        # The lake and the output directory are two records of the same thing —
        # attempts — so an index of attempts is their union, ordered by identity
        # before either is asked to skip a page. Two sources read separately and
        # then merged is what makes the order true; asking each for a slice and
        # concatenating would put the same row on two pages or lose it.
        items = [self._summary(row) for row in rows] + self._legacy_headers()
        items.sort(key=lambda item: item['id'])
        return {"items": items[offset:offset + limit],
                "total": len(items), "offset": offset, "limit": limit}

    def console(self):
        """Cheap attempt counts for the live card.

        The full attempt index reads every manifest in the legacy directory.
        That belongs to ``research.runs``; a one-second stream only needs the
        counts, so it asks the lake for a count and the directory for entries.
        """
        lake = self.data.scan(SQLQuery('SELECT count(*) AS n FROM runs')).table.to_pylist()[0]['n']
        folder = self._legacy()
        archived = sum(1 for item in folder.iterdir() if item.is_dir()) if folder else 0
        return {'lake': lake, 'archived': archived, 'total': lake + archived}

    def detail(self, identity, offset=0, limit=50):
        if type(offset) is not int or type(limit) is not int or offset < 0 or limit < 0:
            raise ValueError('offset and limit must be non-negative integers')
        with self.data.transaction(readonly=True):
            rows = self.rows('runs', identity)
            if not rows:
                # Not in the lake, so the attempt is one of the older ones, and
                # the older ones were saved as documents. It is looked up by the
                # name in the address and read from the directory of that name.
                return self._legacy_detail(identity, offset, limit)
            value = self._read(identity, include_result=False)
            value.pop('result')
            row = rows[0]
            manifest = row['manifest']
            filters = (Filter('run_id', 'eq', identity),)
            trades = self.data.scan(TableQuery('run_trades', filters, order=('position',),
                                                limit=limit, offset=offset)).table.to_pylist()
            trades = [{key: item for key, item in trade.items() if key not in {'run_id', 'position'}} for trade in trades]
            total = self.data.scan(SQLQuery('SELECT count(*) AS n FROM run_trades WHERE run_id=?', (identity,))).table.to_pylist()[0]['n']
            count = self.data.scan(SQLQuery('SELECT count(*) AS n FROM run_equity WHERE run_id=?', (identity,))).table.to_pylist()[0]['n']
            stride = max(1, (count + 799) // 800)
            equity = self.data.scan(SQLQuery('SELECT "at",equity FROM run_equity WHERE run_id=? '
                'AND (position % ? = 0 OR position=?) ORDER BY position', (identity, stride, count - 1))).table.to_pylist()
            value['trades_total'] = total
            value['equity_sampling'] = {'total': count, 'stride': stride}
            evidence = [{'file': reference, 'sha256': row['hashes'][name]} for name, reference in (
                ('manifest', f'lake:runs/{identity}#manifest'), ('metrics', f'lake:runs/{identity}#metrics'),
                ('result', f'lake:runs/{identity}'), ('trace', f'lake:run_events/{identity}'))]
        return {**value, "manifest": manifest, "trades": trades,
                "trades_total": value["trades_total"], "equity": equity,
                "evidence": evidence, "offset": offset, "limit": limit}


def build_protocol(modules: Modules) -> Protocol:
    """用显式模块端口组装唯一协议入口。"""

    return Protocol(modules)


def save_backtest(data: DataPort, request: BacktestRequest, value: Mapping[str, Any]) -> None:
    effective_config = value["effective_config"]
    manifest = {
        "schema": 1, "run_id": request.run_id, "strategy_id": request.strategy_id,
        "status": "succeeded", "dataset_id": request.dataset_id,
        "parameters": dict(request.parameters),
        "effective_config": effective_config,
        "config_hash": value.get("config_hash"),
        "source_hashes": value.get("provenance", {}).get("source_hashes", {}),
        "data_hash": value.get("provenance", {}).get("data_hash"),
        "execution_hash": value.get("provenance", {}).get("execution_hash"),
        "limitations": ["运行结果未经历史资格认定。"],
        "note": "运行结果未经历史资格认定。",
    }
    research = Research(data)
    core = ('run_id', 'strategy_id', 'dataset_id', 'first_at', 'last_at', 'steps',
            'fills', 'final_cash', 'final_equity', 'pending_orders')
    excluded = {*core, 'id', 'equity', 'trades', 'trace', 'positions'}
    metadata = {key: item for key, item in value.items() if key not in excluded}
    trace = value.get('trace', {})
    if not isinstance(trace, Mapping) or any(not isinstance(items, list) for items in trace.values()):
        raise TypeError('account trace must contain event lists')
    trials = []
    if 'search' in metadata:
        search = dict(metadata['search'])
        trials = search.pop('trials')
        metadata['search'] = search
    run_id = request.run_id
    row = {key: value[key] for key in core}
    from hashlib import sha256
    hashes = {name: sha256(json.dumps(item, ensure_ascii=False, sort_keys=True,
               separators=(',', ':'), allow_nan=False).encode()).hexdigest()
              for name, item in (('manifest', manifest), ('metrics', value['metrics']),
                                 ('result', value), ('trace', trace))}
    row.update(status='succeeded', manifest=manifest, metadata=metadata,
               trace_sections=list(trace), result_fields=list(value), hashes=hashes)
    with data.transaction():
        research.write('runs', [row])
        research.write('run_equity', [dict(run_id=run_id, position=index, **item)
                                     for index, item in enumerate(value.get('equity', []))])
        research.write('run_trades', [dict(run_id=run_id, position=index, **item)
                                     for index, item in enumerate(value.get('trades', []))])
        research.write('run_positions', [dict(run_id=run_id, symbol=symbol, shares=shares)
                                        for symbol, shares in value['positions'].items()])
        research.write('run_events', [dict(run_id=run_id, section=section, position=index, value=item)
                                     for section, items in trace.items()
                                     for index, item in enumerate(items)])
        links = []
        for index, trial in enumerate(trials):
            stored = research.result(trial['run_id'])
            links.append(dict(run_id=run_id, position=index, trial_id=trial['run_id'],
                              extra={key: item for key, item in trial.items()
                                     if key not in stored or item != stored[key]},
                              removed=[key for key in stored if key not in trial]))
        research.write('run_trials', links)


def save_failed_backtest(data: DataPort, run_id: str, error: Exception,
                         partial: object | None) -> str:
    value = {"run_id": run_id, "code": getattr(error, "code", "run_failed"),
             "detail": str(error), "partial": _json_value(partial) if partial is not None else None}
    Research(data).write('run_failures', [value])
    return f"lake:run_failures/{run_id}"


class CollectionPort:
    def __init__(self, collect):
        self.collect = collect
        self.data = collect.data

    def start(self):
        self.collect.start()

    def close(self):
        self.collect.close()

    def handle(self, operation, value):
        if operation == 'collection.describe':
            return self.collect.sources.describe()
        if operation == 'collection.run':
            return self.collect.run(value)
        if operation == 'collection.inspect':
            source = self.collect.sources.get(value['source_id'])
            return self.collect.methods.inspect(source, value)
        # Existing source operations retain their registered structured contract.
        return self.collect.handle(operation, value)





def build_backend(root: Path) -> Protocol:
    """Compose the project once from the protocol data registry."""

    from collect.core import Collect
    from collect.methods import Methods
    from collect.sources import Sources
    from market.views import Views

    project = Path(root).resolve()
    data = build_data(project)
    sources = Sources(data)
    registry = sources.describe()
    datasets = registry.get("datasets", [])
    benchmarks_config = registry.get("benchmarks", [])
    if (not isinstance(datasets, list) or not isinstance(benchmarks_config, list)
            or any(not isinstance(item, dict) or not item.get("id") for item in datasets)
            or any(not isinstance(item, dict) or not item.get("id") for item in benchmarks_config)):
        raise ValueError("data registry datasets and benchmarks must be named records")
    from plugins.data import Settlement
    settlement_type = Settlement
    methods = Methods(data)
    sources_port = Collect(sources, methods)
    benchmarks = Benchmarks(data, benchmarks_config)
    backtests = KernelBacktestPort(
        data, settlement_type, benchmarks,
        datasets=datasets, research=Research(data),
    )
    from radar import Radar
    radar = Radar(data)
    commands = CommandPort(project, backtests, data, console=(
        ("collection", "行情采集 · 数据源", "collection.automatic", sources_port.console),
        ("research", "策略研究 · 回测", "research.runs", backtests.console),
        ("radar", "国家队雷达", "radar.flow", radar.console),
    ))
    return Protocol(Modules(backtests, backtests, CollectionPort(sources_port), Views(data, sources), commands, radar))


class KernelBacktestPort:
    """把固定 Kernel 适配成统一协议中的一个端口。"""

    def __init__(self, data: DataPort, settlement_type, benchmarks=None, *, datasets=(), research=None) -> None:
        if not callable(settlement_type):
            raise TypeError("settlement plugin must be callable")
        from core.kernel import Kernel
        self._kernel = Kernel(data, _load_registered_strategy, _query, settlement_type)
        self._data = data
        self._benchmarks = benchmarks
        self._datasets = tuple(datasets)
        self._research = research if research is not None else Research(data)
        self._jobs: dict[str, dict] = {}
        self._jobs_lock = threading.Lock()
        self._latest_job: str | None = None
        self._strategy_count: int | None = None

    def handle(self, operation: str, data: JsonValue) -> PortResult | JsonValue:
        if operation == "predict.run":
            if not isinstance(data, dict) or set(data) != {"request", "account"}:
                raise ValueError("prediction requires request and account")
            account = data["account"]
            accounts, pending = _prediction_accounts(account)
            prediction = self._kernel.predict(parse_backtest_request(data["request"]), accounts, pending=pending)
            return _json_value(prediction)
        if operation == "backtest.strategies":
            from strategy import catalog
            items = catalog()
            requirements = {}
            for item in items:
                strategy = _load_registered_strategy(item["module"], item["defaults"])
                requirements[item["module"]] = _config_value(strategy.requirements())
            datasets = list(self._datasets)
            return {"items": items, "availability": {
                "ready": bool(datasets), "datasets": datasets,
                "requirements": requirements,
                "issues": [] if datasets else [{
                    "code": "historical_data_unavailable",
                    "message": "尚无可用历史数据集。",
                }],
            }}
        if operation == "backtest.prepare":
            request = parse_backtest_request(data)
            try:
                prepared = self._kernel.prepare(request)
            except (BacktestError, DataError, TypeError, ValueError) as error:
                return {"ready": False,
                        "effective_params": getattr(error, "effective_params", dict(request.parameters)),
                        "requirements": getattr(error, "requirements", {}),
                        "config_hash": None,
                        "effective_config": getattr(error, "effective_config", {}),
                        "issues": [{"code": getattr(error, "code", "invalid_input"),
                                    "message": str(error)}]}
            return {"ready": True, "effective_params": prepared.effective_config["params"],
                    "requirements": prepared.effective_config["requirements"],
                    "config_hash": prepared.config_hash,
                    "effective_config": prepared.effective_config, "issues": []}
        if operation == "research.runs":
            payload = data if isinstance(data, dict) else {}
            return self._research.list(limit=payload.get("limit", 200),
                                       offset=payload.get("offset", 0))
        if operation == "research.run":
            if not isinstance(data, dict):
                raise TypeError("operation data must be an object")
            return self._research.detail(data["id"], data.get("offset", 0), data.get("limit", 50))
        if operation == "research.benchmarks":
            return self._benchmarks.list()
        if operation == "research.benchmark":
            if not isinstance(data, dict):
                raise TypeError("operation data must be an object")
            return self._benchmarks.series(data["id"], data.get("start"), data.get("end"))
        if operation == "backtest.submit":
            request = parse_backtest_request(data)
            return self._submit(request, _search(data, request))
        if operation == "backtest.job":
            return self._job(data if isinstance(data, dict) else {})
        if operation != "backtest.run":
            raise BacktestError("unsupported_operation", operation)
        request = parse_backtest_request(data)
        search = _search(data, request)
        job = self._new_job(request, search)
        return PortResult(
            "resource", "lianghua:backtest-result",
            "urn:lianghua:ui:output:backtest.run:v1", self._work(job, request, search),
        )

    def _value(self, request: BacktestRequest, search: SearchSpec | None,
               progress=None) -> JsonObject:
        """Run one backtest (or one search) and save what it produced."""
        try:
            if search is None:
                result = self._kernel.run(request)
            else:
                result = self._kernel.search(
                    request, _tracked(search.updater, progress), max_trials=search.max_trials,
                    metric=search.metric, direction=search.direction,
                )
        except BacktestError as error:
            if error.code == "busy":
                raise
            if search is None:
                partial = getattr(error, "partial_result", None)
                error.evidence_ref = save_failed_backtest(self._data, request.run_id, error, partial)
            else:
                error.evidence_ref = self._save_search_failure(request, error)
            raise
        if search is None:
            value = _result_data(result, request, self._benchmarks)
            save_backtest(self._data, request, value)
        else:
            try:
                value = self._save_search(request, search, result)
            except BacktestError as error:
                if error.code == "busy":
                    raise
                if not getattr(error, "evidence_ref", None):
                    error.evidence_ref = self._save_search_failure(request, error)
                raise
        return value

    # -- background jobs ---------------------------------------------------
    #
    # A backtest is minutes long; the transport budget is twenty seconds. Run
    # inside the request and the caller gets a 504 while the work continues
    # unseen. So the request only submits, and the caller reads the job —
    # the same shape ``collection.*`` already uses for long collections.
    # One job at a time: the kernel holds a single slot, and a second submit
    # would otherwise queue behind a lock it cannot see.

    def _new_job(self, request: BacktestRequest, search: SearchSpec | None) -> dict:
        job = {"job_id": uuid4().hex, "run_id": request.run_id,
               "status": "running", "phase": "search" if search else "run",
               "trials_done": 0, "trials_total": search.max_trials if search else 0,
               "started_at": datetime.now().isoformat(), "finished_at": None,
               "error": None, "code": None, "value": None}
        with self._jobs_lock:
            if self._jobs.get(self._latest_job, {}).get("status") == "running":
                raise BacktestError("busy", "a backtest is already running")
            self._jobs[job["job_id"]] = job
            self._latest_job = job["job_id"]
        return job

    def _submit(self, request: BacktestRequest, search: SearchSpec | None) -> PortResult:
        job = self._new_job(request, search)
        view = _job_view(job)
        thread = threading.Thread(target=self._work, args=(job, request, search),
                                  kwargs={"background": True}, daemon=True)
        try:
            thread.start()
        except RuntimeError as error:
            self._fail_job(job, error)
            raise
        return PortResult("operation", "lianghua:backtest-job",
                          "urn:lianghua:ui:output:backtest.submit:v1", view)

    def _fail_job(self, job: dict, error: BaseException) -> None:
        with self._jobs_lock:
            job.update(status="failed", error=f"{type(error).__name__}: {error}",
                       code=getattr(error, "code", None), finished_at=datetime.now().isoformat())

    def _work(self, job: dict, request: BacktestRequest, search: SearchSpec | None, *, background=False):
        try:
            value = self._value(request, search, job)
        except BaseException as error:
            self._fail_job(job, error)
            if not background:
                raise
            return None
        with self._jobs_lock:
            job.update(status="succeeded", value=value if background else None,
                       finished_at=datetime.now().isoformat())
        return value

    def _strategy_total(self):
        if self._strategy_count is None:
            import pkgutil
            from strategy import PACKAGE
            package = import_module(PACKAGE)
            self._strategy_count = sum(1 for item in pkgutil.iter_modules(package.__path__)
                                       if not item.ispkg and not item.name.startswith('_'))
        return self._strategy_count

    def console(self):
        """One card for strategy research and its backtest runner."""
        with self._jobs_lock:
            job = self._jobs.get(self._latest_job, {}).copy()
        level, summary = {
            None: ('idle', '暂无回测任务'),
            'running': ('ok', '回测运行中'),
            'succeeded': ('ok', '最近回测已完成'),
            'failed': ('error', '最近回测失败'),
        }[job.get('status')]
        try:
            attempts = self._research.console()['total']
        except Exception:
            attempts, level = None, 'error' if level == 'idle' else 'warn'
        facts = [{'label': '策略数', 'value': self._strategy_total()},
                 {'label': '回测尝试', 'value': attempts}]
        if job:
            facts.extend([{'label': '运行 ID', 'value': job['run_id']},
                          {'label': '运行中任务', 'value': 1 if job['status'] == 'running' else 0}])
        if job.get('trials_total'):
            facts.append({'label': '参数尝试', 'value': f"{job['trials_done']}/{job['trials_total']}"})
        events = [{'at': job['finished_at'] or job['started_at'], 'label': job['run_id'],
                   'detail': (job['error'] or summary)[:200], 'level': level}] if job else []
        return [{'key': 'research', 'label': '策略研究 · 回测', 'level': level,
                 'summary': f'{self._strategy_total()} 个策略 · {summary}',
                 'facts': facts, 'events': events, 'detail': 'research.runs'}]

    def _job(self, payload: JsonValue) -> PortResult:
        identity = payload.get("id") if isinstance(payload, dict) else None
        with self._jobs_lock:
            job = self._jobs.get(identity) if identity else self._jobs.get(self._latest_job)
            view = _job_view(job) if job is not None else _job_view(None)
        return PortResult("resource", "lianghua:backtest-job",
                          "urn:lianghua:ui:output:backtest.job:v1", view)

    def _save_search_failure(self, request: BacktestRequest, error: BacktestError) -> str:
        completed = getattr(error, "completed_trials", ())
        for trial in completed:
            save_backtest(self._data, trial.request, _result_data(trial.response, trial.request, self._benchmarks))
        failed_request = getattr(error, "failed_request", request)
        partial = getattr(error, "partial_result", None)
        evidence = {
            "completed_trials": [
                _result_data(trial.response, trial.request, self._benchmarks) for trial in completed
            ],
            "failed_request": _json_value(failed_request),
            "partial": _json_value(partial) if partial is not None else None,
        }
        if isinstance(partial, Mapping):
            evidence.update(_json_value(partial))
        if hasattr(error, "failed_values"):
            evidence["failed_values"] = _json_value(error.failed_values)
        if hasattr(error, "trial_index"):
            evidence["trial_index"] = error.trial_index
        return save_failed_backtest(self._data, request.run_id, error, evidence)

    def _save_search(self, request: BacktestRequest, spec: SearchSpec, result) -> JsonObject:
        from strategy import canonical_hash

        trials = []
        for trial in result.trials:
            value = _result_data(trial.response, trial.request, self._benchmarks)
            value["score"] = trial.score
            trials.append(value)
            save_backtest(self._data, trial.request, value)
            value["trial_config_hash"] = value.pop("config_hash")
        best = result.trials[result.best_index]
        value = dict(_result_data(best.response, best.request, self._benchmarks))
        effective_config = dict(value["effective_config"])
        declaration = dict(spec.declaration)
        declaration["base_parameters"] = dict(request.parameters)
        effective_config["search"] = declaration
        summary_hash = canonical_hash(effective_config)
        provenance = dict(value.get("provenance", {}))
        provenance["effective_config"] = effective_config
        provenance["config_hash"] = summary_hash
        value.update({
            "id": request.run_id,
            "run_id": request.run_id,
            "parameters": dict(best.request.parameters),
            "effective_config": effective_config,
            "config_hash": summary_hash,
            "provenance": provenance,
            "search": {
                "metric": spec.metric,
                "direction": spec.direction,
                "best_run_id": best.request.run_id,
                "best_index": result.best_index,
                "trials": trials,
            },
        })
        summary_request = replace(request, parameters=dict(best.request.parameters))
        save_backtest(self._data, summary_request, value)
        return value


def _prediction_accounts(value):
    if not isinstance(value, dict) or set(value) != {"start", "end", "pending", "days"}:
        raise ValueError("account requires start, end, pending and days")
    if not isinstance(value["pending"], list) or not isinstance(value["days"], list):
        raise ValueError("pending and days must be lists")

    def number(raw, name):
        if not isinstance(raw, str):
            raise ValueError(f"{name} must be a decimal string")
        try:
            result = Decimal(raw)
        except InvalidOperation as error:
            raise ValueError(f"invalid {name}") from error
        if not result.is_finite() or result < 0:
            raise ValueError(f"{name} must be finite and nonnegative")
        return result

    def positions(raw, name):
        if not isinstance(raw, dict):
            raise ValueError(f"{name} must be an object")
        result = {}
        for symbol, quantity in raw.items():
            if not isinstance(symbol, str) or not symbol or type(quantity) is not int or quantity < 0:
                raise ValueError(f"{name} requires nonnegative whole shares")
            result[symbol] = Decimal(quantity)
        return result

    accounts = {}
    for day in value["days"]:
        if not isinstance(day, dict) or set(day) != {"at", "cash", "equity", "positions", "sellable"}:
            raise ValueError("each account day requires at, cash, equity, positions and sellable")
        if not isinstance(day["at"], str):
            raise ValueError("account timestamp must be ISO text")
        at = datetime.fromisoformat(day["at"])
        snapshot = AccountSnapshot(at, number(day["cash"], "cash"), number(day["equity"], "equity"),
                                   positions(day["positions"], "positions"), positions(day["sellable"], "sellable"))
        if at.date() in accounts:
            raise ValueError("duplicate account day")
        accounts[at.date()] = snapshot
    return accounts, value["pending"]


# A batch id has to leave room for the suffix this port appends to each interval.
INTERVAL_SUFFIX = len("-interval-0001")


class CommandPort:
    """CLI transport operations; no command owns a business execution path."""

    def __init__(self, root: Path, backtests: ModulePort, data: DataPort, *, console=()) -> None:
        self._root = Path(root).resolve()
        self._backtests = backtests
        self._data = data
        self._console = console
        self._started_at = time.time()
        self._snapshot = None
        self._stop_console = threading.Event()
        self._console_thread = None
        self._paper_job: dict = {"status": "idle", "config": None, "started_at": None,
                                 "finished_at": None, "error": None, "run_id": None}
        self._paper_lock = threading.Lock()
        self._paper_open_tried: dict[str, float] = {}
        self._paper_quote_cache: tuple[float, tuple[str, ...], dict[str, dict]] = (0.0, (), {})
        self._paper_check_at = 0.0
        self._quote_fetcher = None
        self._recorded = set()
        self._define_events()

    # One append-only fact table for the whole system. Module events and read
    # failures used to exist only in the last in-memory snapshot; a restart
    # erased them. Each row is keyed by what happened, so the once-a-second
    # console refresh replays the same facts without growing the table.
    _EVENT_COLUMNS = {
        'event_id': 'VARCHAR', 'at': 'VARCHAR', 'service': 'VARCHAR',
        'level': 'VARCHAR', 'label': 'VARCHAR', 'detail': 'VARCHAR',
        'payload': 'JSON',
    }

    def _define_events(self):
        if self._data is None:
            return
        # Append-only: no updatable columns. A replayed fact is skipped, never
        # rewritten, so what was observed stays what was recorded.
        self._data.define(TableDef('system_events', self._EVENT_COLUMNS,
                                   ('event_id',), ()))

    @staticmethod
    def _instant(value):
        """One column, one clock: an ISO instant in local time, never raw.

        Modules disagree about timezones -- the radar publishes UTC, the
        collector publishes local wall time -- and the log used to print both
        verbatim, so a scan at 10:30 local sat above the 06:21 line reading
        "02:30". The axis was right; the label lied. Normalise at the boundary
        so a reader never has to know which module wrote the line.
        """
        if not value:
            return ''
        try:
            at = datetime.fromisoformat(str(value))
        except ValueError:
            return str(value)
        return (at.astimezone().replace(tzinfo=None) if at.tzinfo is not None else at).isoformat()

    def _record_events(self, events):
        if self._data is None or not events:
            return
        from hashlib import sha256
        rows = []
        for event in events:
            detail = str(event.get('detail') or '')[:2000]
            label = str(event.get('label') or '')
            at = self._instant(event.get('at'))
            raw = '|'.join((str(at), str(event.get('level') or ''), label, detail))
            # `service` is table metadata only; the payload stays the exact
            # event the module published, so readers see the original shape.
            payload = {key: value for key, value in event.items() if key != 'service'}
            rows.append({
                'event_id': sha256(raw.encode('utf-8')).hexdigest(),
                'at': str(at), 'service': str(event.get('service') or ''),
                'level': str(event.get('level') or ''), 'label': label, 'detail': detail,
                'payload': payload,
            })
        new = [row for row in rows if row['event_id'] not in self._recorded]
        if new:
            self._data.put_rows('system_events', new, keys=('event_id',), on_conflict='skip')
        self._recorded = {row['event_id'] for row in rows}

    def _stored_events(self, limit):
        """Newest facts from the shared table, or None when no store is present."""
        if self._data is None:
            return None
        try:
            # Read a window by write order, then order by when it happened.
            # `rowid` alone was never an ordering: one insert is a set
            # operation, so a batch of two events came back in whatever order
            # the planner chose and the newest line could sit anywhere. The
            # instant is the one axis a log has. Ordering in Python also lets
            # rows written before the clock was unified -- still carrying a
            # "+00:00" suffix that sorts wrongly as text -- land in the right
            # place instead of waiting for a migration.
            sql = ('SELECT payload FROM lake.main.system_events '
                   'ORDER BY rowid DESC LIMIT ?')
            rows = self._data.scan(SQLQuery(sql, (limit * 4,))).table.to_pylist()
        except Exception:
            return None
        events = [{**payload, 'at': self._instant(payload.get('at'))}
                  for payload in (json.loads(row['payload']) for row in rows)]
        events.sort(key=lambda event: event['at'], reverse=True)
        return events[:limit]

    def start(self):
        self._snapshot = self._read_console()
        self._console_thread = threading.Thread(target=self._refresh_console, daemon=True)
        self._console_thread.start()

    def close(self):
        self._stop_console.set()
        if self._console_thread is not None:
            self._console_thread.join(timeout=1)

    def _refresh_console(self):
        while not self._stop_console.wait(1):
            try:
                self._snapshot = self._read_console()
                if time.monotonic() - self._paper_check_at >= 30.0:
                    self._paper_check_at = time.monotonic()
                    self._maybe_execute_paper_open(paper.report(self._root))
            except Exception as error:
                at = datetime.now().isoformat()
                self._snapshot = {"at": time.time(), "modules": [{
                    "key": "service", "label": "系统日志", "level": "error",
                    "summary": "中控台读取失败", "facts": [], "detail": "service.info",
                    "events": [{"at": at, "label": "刷新失败", "level": "error", "detail": str(error)}]}]}

    def _read_console(self):
        modules, errors = [], []
        for key, label, detail, read in self._console:
            try:
                modules.extend(read())
            except Exception as error:
                errors.append((label, str(error)))
                modules.append({'key': key, 'label': label, 'level': 'error', 'summary': str(error)[:200],
                                'facts': [], 'events': [], 'detail': detail})
        events = []
        for module in modules:
            for event in module.get('events', ()):
                events.append(dict(event, service=module.get('key', '')))
        events.extend({'at': datetime.now().isoformat(), 'service': 'service',
                       'label': label, 'detail': str(detail)[:200], 'level': 'error'}
                      for label, detail in errors)
        self._record_events(events)
        return {'at': time.time(), 'modules': [self._log_card(modules, errors)] + modules}

    def _log_card(self, modules, errors):
        """A log is facts that already happened, ordered by when they happened.

        Severity and liveness belong on the line, not ahead of time: promoting
        running jobs or errors to the top broke the one axis a log has. Current
        readings live in each module's ``tasks`` and never enter this feed.
        """
        # The shared table is the fact source; the in-memory modules are only a
        # fallback for callers without a store. Both keep one axis: when it
        # happened, newest first. Current readings stay in each module's tasks.
        # The rail is a scroll viewport: cap it high enough that history can
        # actually scroll, but bounded so a stalled console cannot ship a huge
        # snapshot every second.
        events = self._stored_events(200)
        if events is None:
            events = [dict(event, service=module.get('key', ''), at=self._instant(event.get('at')))
                      for module in modules for event in module.get('events', ())]
            events.extend({'at': datetime.now().isoformat(), 'service': 'service',
                           'label': label, 'detail': detail[:200], 'level': 'error'}
                          for label, detail in errors)
            events.sort(key=lambda event: (
                datetime.fromisoformat(event['at']).timestamp() if event.get('at') else float('-inf'),
            ), reverse=True)
            events = events[:20]
        failed = sum(module['level'] == 'error' for module in modules)
        warned = sum(module['level'] == 'warn' for module in modules)
        level = 'error' if failed or errors else 'warn' if warned else 'ok'
        seconds = int(time.time() - self._started_at)
        uptime = f'{seconds // 3600} 小时 {(seconds % 3600) // 60} 分' if seconds >= 3600 else f'{seconds // 60} 分'
        summary = {'ok': '各模块运行正常', 'warn': f'{warned} 个模块需要注意',
                   'error': f'{failed + len(errors)} 个模块异常'}[level]

        # A count is the card's reading; the names behind it belong to hover.
        # Keeping them in a `detail` field preserves the compact number without
        # a second panel or a second copy of the same fact.
        def describe(items):
            return '；'.join(
                f"{item.get('label') or item.get('key') or '未命名模块'}：{item.get('summary', '')}"
                for item in items)

        error_fact = {'label': '异常模块', 'value': failed + len(errors)}
        error_detail = describe([module for module in modules if module.get('level') == 'error']
                                + [{'label': label, 'summary': detail} for label, detail in errors])
        if error_detail:
            error_fact['detail'] = error_detail
        warn_fact = {'label': '注意模块', 'value': warned}
        warn_detail = describe([module for module in modules if module.get('level') == 'warn'])
        if warn_detail:
            warn_fact['detail'] = warn_detail
        return {'key': 'service', 'label': '系统日志', 'level': level, 'summary': summary,
                'facts': [{'label': '运行时间', 'value': uptime}, error_fact, warn_fact],
                'events': events[:20], 'detail': 'service.info'}

    def _paper_quotes(self, symbols: list[str], *, max_age: float = 10.0) -> dict[str, dict]:
        from collect.methods import SinaQuotes

        wanted = tuple(sorted({normalize_security_id(str(s)) for s in symbols}))
        if not wanted:
            return {}
        now_m = time.monotonic()
        cached_at, cached_keys, cached_data = self._paper_quote_cache
        if max_age > 0 and now_m - cached_at < max_age and set(wanted) <= set(cached_keys):
            return {sym: cached_data[sym] for sym in wanted if sym in cached_data}
        fetch = SinaQuotes.snapshot if self._quote_fetcher is None else self._quote_fetcher
        quotes = fetch(list(wanted))
        self._paper_quote_cache = (now_m, wanted, quotes)
        return quotes

    def _paper_liquidity(self, dataset: str, as_of: str, symbols: list[str]) -> tuple[dict[str, float], dict[str, float]]:
        bars_ref = self._data.manifest(dataset)["inputs"]["bars"]
        table_name = bars_ref[5:]
        definition = self._data.definition(table_name)
        day_param = date.fromisoformat(as_of) if definition.columns.get("date") == "DATE" else as_of
        aliases = sorted({a for s in symbols
                          for a in (normalize_security_id(s), normalize_security_id(s).split(".")[-1])})
        quoted = '"' + table_name.replace('"', '""') + '"'
        norm_expr = ("CASE WHEN contains(code, '.') THEN lower(code) "
                     "WHEN starts_with(code, '6') THEN 'sh.' || code ELSE 'sz.' || code END")
        sql = (
            f"SELECT norm_code, avg(amount) AS amount20, avg(volume) AS volume20 FROM ("
            f"  SELECT {norm_expr} AS norm_code, amount, volume, "
            f"         row_number() OVER (PARTITION BY {norm_expr} ORDER BY date DESC) AS rn "
            f"  FROM {quoted} "
            f"  WHERE code IN ? AND date <= ? AND volume > 0 AND amount > 0"
            f") WHERE rn <= 20 GROUP BY norm_code"
        )
        rows = self._data.scan(SQLQuery(sql, (aliases, day_param))).table.to_pylist()
        amount20 = {str(r["norm_code"]): float(r["amount20"]) for r in rows if r["amount20"] is not None}
        volume20 = {str(r["norm_code"]): float(r["volume20"]) for r in rows if r["volume20"] is not None}
        return amount20, volume20

    def _paper_execute_open(self, config: Path, *, now: datetime | None = None) -> dict:
        from core.calculation import FeePolicy, TaxPolicy, TradeRules
        from plugins.data import Settlement

        with self._paper_lock:
            book = paper.report(self._root)
            if not book["rows"]:
                raise ValueError("paper ledger has not been opened")
            if book["config"] and book["config"] != config.name:
                raise ValueError("paper account has a different frozen method")
            plan = book.get("plan")
            if not plan:
                if book.get("session"):
                    return book
                raise ValueError("no saved instructions for this session")
            document = json.loads(config.read_text(encoding="utf-8"))
            request = {key: value for key, value in document.items() if key != "intervals"}
            dataset = str(request["dataset_id"])
            day = str(plan["next_session"])
            request.update(start=book["paper_start"] or day, end=day, accounting="account",
                           run_id=f"paper-open-{uuid4().hex[:8]}", benchmark_id="hs300")
            parsed = parse_backtest_request(request)
            sp = parsed.settlement_parameters
            limits, execution = Settlement.resolve(
                limits=sp.get("limits"),
                execution=sp.get("execution"),
                accounting=sp.get("accounting", "account"),
            )
            policy_ref = self._data.manifest(dataset)["inputs"]["account_policy"]
            policy = self._data.object(policy_ref)
            policy_hash = self._data.evidence(policy_ref)
            rules = TradeRules(
                execution,
                FeePolicy.from_mapping(policy["fees"], policy_hash),
                TaxPolicy.from_mapping(policy["tax"], policy_hash),
            )
            needed = sorted({str(o["symbol"]) for o in plan["orders"]}
                            | set((book["today"] or {}).get("positions") or ()))
            quotes = self._paper_quotes(needed, max_age=0.0) if needed else {}
            amount20, volume20 = self._paper_liquidity(dataset, str(plan["as_of"]), needed) if needed else ({}, {})
            return paper.execute_open_quotes(
                self._root,
                rules=rules,
                limits=limits,
                liquidity_as_of=date.fromisoformat(str(plan["as_of"])),
                amount20=amount20,
                volume20=volume20,
                quotes=quotes,
                now=now,
                exclude_st=_market_excludes_st(request),
            )

    def _maybe_execute_paper_open(self, book: dict) -> None:
        from zoneinfo import ZoneInfo

        if self._data is None or not book.get("rows") or not book.get("config"):
            return
        plan = book.get("plan")
        if not plan or self._paper_job.get("status") == "running":
            return
        day = str(plan.get("next_session") or "")
        if not day:
            return
        session = book.get("session")
        if isinstance(session, dict) and session.get("at") == day:
            return
        zone = ZoneInfo("Asia/Shanghai")
        now = datetime.now(zone)
        if now.date().isoformat() != day or now.strftime("%H:%M:%S") < "09:30:00":
            return
        config = (self._root / str(book["config"])).resolve()
        if not config.is_file() or self._root not in config.parents:
            return
        now_m = time.monotonic()
        if now_m - self._paper_open_tried.get(day, 0.0) < 60.0:
            return
        self._paper_open_tried[day] = now_m

        def work():
            try:
                self._paper_execute_open(config)
                self._paper_job.update(status="succeeded", error=None, finished_at=datetime.now().isoformat())
            except BaseException as error:  # noqa: BLE001
                self._paper_job.update(status="failed", error=f"{type(error).__name__}: {error}",
                                       finished_at=datetime.now().isoformat())

        threading.Thread(target=work, daemon=True).start()

    def _paper_state(self) -> dict:
        """The ledger plus real-time intraday MTM and replay progress."""
        report = paper.report(self._root)
        self._maybe_execute_paper_open(report)
        live = None
        session = report.get("session")
        today_pos = (report.get("today") or {}).get("positions") or {}
        if self._data is not None and report.get("rows"):
            symbols = sorted(session["positions"]) if isinstance(session, dict) else sorted(today_pos)
            if isinstance(session, dict) or (symbols and report.get("config")
                                             and (self._root / str(report["config"])).is_file()):
                try:
                    quotes = self._paper_quotes(symbols, max_age=10.0) if symbols else {}
                    live = paper.mark_live(report, quotes)
                except Exception:  # noqa: BLE001 - quote outage must never break ledger reads
                    live = paper.mark_live(report, {}) if isinstance(session, dict) else None
        report["live"] = live
        report["job"] = dict(self._paper_job)
        return report

    def _paper_work(self, config: Path, end: str | None) -> None:
        """Execute opening fills live (>=09:30) or settle EOD close (>=15:00)."""
        from zoneinfo import ZoneInfo
        from plugins.data import Settlement
        try:
            document = json.loads(config.read_text(encoding="utf-8"))
            request = {key: value for key, value in document.items() if key != "intervals"}
            book = paper.report(self._root)
            if book["config"] and book["config"] != config.name:
                raise ValueError("paper account has a different frozen method")
            zone = ZoneInfo("Asia/Shanghai")
            now = datetime.now(zone)
            plan = book.get("plan")
            if (book["rows"] and plan and plan.get("next_session") == now.date().isoformat()
                    and now.strftime("%H:%M:%S") >= "09:30:00"
                    and (not end or end < plan["next_session"] or now.strftime("%H:%M:%S") < "15:00:00")):
                self._paper_execute_open(config, now=now)
                self._paper_job.update(status="succeeded", error=None, finished_at=datetime.now().isoformat())
                return
            if not end:
                raise ValueError("paper requires the latest priced session")
            closing = datetime.fromisoformat(end + "T15:00:00").replace(tzinfo=zone)
            if now < closing:
                raise ValueError("paper session has not closed")
            request.update(start=book["paper_start"] or end, end=end, accounting="account",
                           run_id=f"paper-{uuid4().hex[:12]}", benchmark_id="hs300")
            dataset = request["dataset_id"]
            if not book["rows"]:
                self._traded(dataset, end)
                cash = float(request["initial_cash"])
                paper.record(self._root, config=config.name, strategy=request["module"], start=end,
                             run_id=request["run_id"], last_at=end, final_equity=cash,
                             initial_cash=cash, equity=[{"at": end, "equity": cash}])
            elif book["today"]["at"] != end:
                session = book.get("session")
                active_plan = (session["executed_plan"]
                               if isinstance(session, dict) and session.get("at") == end
                               else book["plan"])
                if not active_plan or active_plan["next_session"] != end or active_plan["as_of"] != book["today"]["at"]:
                    raise ValueError("no saved instructions for this session")
                previous = [row["executed_plan"] for row in book["rows"] if "executed_plan" in row]
                symbols = sorted({o["symbol"] for item in [*previous, active_plan] for o in item["orders"]}
                                 | set(book["today"]["positions"]))
                if symbols:
                    parsed = parse_backtest_request(request)
                    market = {**parsed.market, "codes": symbols}
                    params = dict(parsed.settlement_parameters)
                    query = DataQuery(dataset, parsed.start.date(), parsed.end.date(), required_fields(()),
                                      1, parsed.price_basis, market=market,
                                      tax=params.get("execution", {}).get("tax", {}).get("model", "fifo"))
                    data = self._data.query(query)
                    Settlement.validate_dataset(data, parsed, **params)
                    settlement = Settlement(parsed.initial_cash, data.policies["fees"],
                                            data.policies["tax_policy"], **params, **Settlement.dataset_parameters(data))
                    row = paper.settle(data, settlement, book["rows"], active_plan, end)
                else:
                    self._traded(dataset, end)
                    if any(row["positions"] or row["cash"] != book["initial_cash"]
                           or row["equity"] != book["initial_cash"] for row in book["rows"]):
                        raise ValueError("cash account does not reconcile with the order history")
                    row = {"at": end, "cash": book["initial_cash"], "equity": book["initial_cash"],
                           "positions": {}, "trades": []}
                paper.append_close(self._root, row, active_plan)
            refreshed = paper.report(self._root)
            if not refreshed["plan"] and not refreshed.get("session"):
                paper.save_plan(self._root, self._paper_plan(request, end))
            self._paper_job.update(status="succeeded", error=None, finished_at=datetime.now().isoformat())
        except BaseException as error:  # noqa: BLE001 - the job must report, not raise
            self._paper_job.update(status="failed", error=f"{type(error).__name__}: {error}",
                                   finished_at=datetime.now().isoformat())

    def _paper_plan(self, request: dict, day: str) -> dict:
        """决策日收盘后算出下一交易日要下的单。

        ``predict`` 要求决策日之前每个交易日都有一份真实账户，所以账户直接取自
        账本（``paper.accounts``），不另编一份；市场范围取当日真正有收盘价的那
        批证券——停牌和退市的票不在其中，它们本来也买不到。这两件事一给对，
        ``predict`` 就从"明天开盘前能用的预测"变成"今晚就能看的明日委托"。
        """
        dataset = str(request["dataset_id"])
        strategy = _load_registered_strategy(str(request["module"]),
                                             dict(request.get("params") or {}))
        bars = int(strategy.requirements().history_bars)
        value = self._data.calendar(dataset)
        sessions = [str(item)[:10] for item in
                    (value.get("sessions") or () if isinstance(value, Mapping) else value)
                    if str(item)[:10] <= day]
        window = sessions[-(bars + 1):]
        if len(window) != bars + 1 or window[-1] != day:
            raise ValueError(
                f"the catalog does not cover the decision session "
                f"(need {bars + 1} sessions ending {day}, got {len(window)} ending "
                f"{window[-1] if window else None})")
        from market import adjust_calendar, save_adjust_calendar
        from collect.exrights import build
        coverage = adjust_calendar(self._data, dataset)
        if coverage and coverage['known_through'] < day:
            save_adjust_calendar(self._data, dataset, build(coverage['known_through'], day, sessions))
        account = paper.accounts(self._root, window)
        states, previous = [], {}
        for item in window:
            state = account[item]
            held = {str(key): int(value) for key, value in state["positions"].items()}
            # 当天买入的票当天不能卖：可卖数量取前一交易日收盘的持仓。
            states.append({"at": f"{item}T15:00:00+08:00",
                           "cash": f"{float(state['cash']):.2f}",
                           "equity": f"{float(state['equity']):.2f}",
                           "positions": held,
                           "sellable": {key: min(shares, previous.get(key, 0)) for key, shares in held.items()}})
            previous = held
        market = dict(request.get("market") or {})
        market["codes"] = self._traded(dataset, day)
        produced = self._backtests.handle("predict.run", {
            "request": {**request, "accounting": "account",
                        "market": market, "start": day, "end": day},
            "account": {"start": day, "end": day, "pending": [], "days": states}})
        value = produced.data if isinstance(produced, PortResult) else produced
        if not isinstance(value, dict):
            raise ValueError("prediction did not return a plan")
        orders = list((value.get("allocation") or {}).get("orders") or ())
        decisions = [item for item in (value.get("allocation") or {}).get("decisions", ())
                     if item["status"] != "ordered"]
        exclude_st = _market_excludes_st(request)
        if exclude_st and orders:
            buy_syms = sorted({normalize_security_id(str(item.get("symbol") or ""))
                               for item in orders if str(item.get("side") or "") == "buy" and item.get("symbol")})
            blocked = self._paper_st_symbols(dataset, day, buy_syms) if buy_syms else set()
            if blocked:
                kept = []
                for item in orders:
                    raw_sym = str(item.get("symbol") or "")
                    norm_sym = normalize_security_id(raw_sym) if raw_sym else ""
                    if str(item.get("side") or "") == "buy" and norm_sym in blocked:
                        decisions.append({
                            "symbol": raw_sym, "side": "buy",
                            "requested_shares": int(item.get("requested_shares") or 0),
                            "status": "skipped", "reason": "st_risk_warning",
                        })
                        continue
                    kept.append(item)
                orders = kept
        return {"as_of": str(value.get("signal_date") or day),
                "next_session": str(value.get("next_session") or ""),
                "orders": [{"symbol": str(item.get("symbol") or ""),
                            "side": str(item.get("side") or ""),
                            "shares": int(item.get("requested_shares") or 0), "reason": item.get("reason")}
                           for item in orders],
                "decisions": decisions,
                "target": value.get("target"),
                "created_at": datetime.now().isoformat()}

    def _paper_st_symbols(self, dataset: str, day: str, symbols: list[str]) -> set[str]:
        """Identify ST / delisting-risk symbols using PIT bars isST, live quotes, and security catalogue."""
        flagged: set[str] = set()
        if not symbols:
            return flagged
        wanted = {normalize_security_id(s) for s in symbols}
        # 1. Check bars.isST on signal day when column exists.
        try:
            bars_ref = self._data.manifest(dataset)["inputs"]["bars"]
            table_name = bars_ref[5:]
            definition = self._data.definition(table_name)
            if "isST" in definition.columns:
                day_param = date.fromisoformat(day) if definition.columns.get("date") == "DATE" else day
                aliases = sorted({a for s in wanted for a in (s, s.split(".")[-1])})
                rows = self._data.table(
                    bars_ref,
                    filters=(Filter("date", "eq", day_param), Filter("code", "in", aliases)),
                    columns=("code", "isST"),
                ).to_pylist()
                for row in rows:
                    if row.get("isST") is not None and float(row["isST"]) == 1.0:
                        flagged.add(normalize_security_id(str(row["code"])))
        except Exception:  # noqa: BLE001
            pass
        # 2. Check security_catalogue code_name when bound.
        try:
            cat_ref = self._data.source("security_catalogue", "records")
            aliases = sorted({a for s in wanted for a in (s, s.split(".")[-1])})
            rows = self._data.table(
                cat_ref, filters=(Filter("code", "in", aliases),), columns=("code", "code_name"),
            ).to_pylist()
            for row in rows:
                if paper.is_st_name(row.get("code_name")):
                    flagged.add(normalize_security_id(str(row["code"])))
        except Exception:  # noqa: BLE001
            pass
        # 3. Check live Sina quotes for today's official exchange abbreviation.
        remaining = sorted(wanted - flagged)
        if remaining:
            try:
                quotes = self._paper_quotes(remaining, max_age=30.0)
                for sym, quote in quotes.items():
                    if isinstance(quote, Mapping) and paper.is_st_name(quote.get("name")):
                        flagged.add(normalize_security_id(sym))
            except Exception:  # noqa: BLE001
                pass
        return flagged

    def _traded(self, dataset: str, day: str) -> list[str]:
        """决策日真正有收盘价的证券，就是预测时的市场范围。

        行情表里还存着指数序列（`sh.000300` 之类），它们有收盘价但不可交易；
        市场范围取「当日有价 ∩ 已登记的成员」，两边都成立才算可选。
        """
        reference = self._data.manifest(dataset)["inputs"]["bars"]
        declared = {normalize_security_id(str(symbol)) for symbol in
                    self._data.manifest(dataset)["scope"]["symbols"]}
        patterns = [entry["code_pattern"] for entry in
                    self._data.registry().get("markets") or ()
                    if isinstance(entry, Mapping) and entry.get("dataset_id") == dataset
                    and entry.get("code_pattern")]
        rows = self._data.table(reference, filters=(Filter("date", "eq", day),),
                                columns=("code",)).to_pylist()
        codes = sorted({normalize_security_id(str(row["code"])) for row in rows
                        if row["code"] is not None})
        codes = [code for code in codes if code in declared
                 and any(re.fullmatch(pattern, code) for pattern in patterns)]
        if not codes:
            raise ValueError(f"the catalog has no prices for {day}")
        return codes

    def handle(self, operation: str, data: JsonValue) -> JsonValue:
        if not isinstance(data, dict):
            raise TypeError("operation data must be an object")
        if operation == "service.info":
            return PortResult("resource", "lianghua:service-info",
                              "urn:lianghua:ui:output:service.info:v1", {"root": str(self._root)})
        if operation == "system.console":
            return self._snapshot if self._snapshot is not None else self._read_console()
        if operation == "paper.report":
            # Reads the append-only ledger only: no catalog scan, no backtest.
            # A page that costs a replay to open is a page nobody opens.
            return PortResult("resource", "lianghua:paper",
                              "urn:lianghua:ui:output:paper.report:v1", self._paper_state())
        if operation == "paper.advance":
            # One replay is longer than the transport's per-request budget, so
            # the work runs in a thread and the caller polls paper.report. The
            # budget stops being able to decide whether a day gets recorded.
            if not isinstance(data, dict):
                raise TypeError("operation data must be an object")
            if self._paper_job.get("status") == "running":
                raise ValueError("a paper replay is already running")
            config = Path(_text(data, "config"))
            if not config.is_absolute() or self._root not in config.parents:
                raise ValueError("paper config must be a file inside the project")
            self._paper_job = {"status": "running", "config": config.name,
                               "started_at": datetime.now().isoformat(),
                               "finished_at": None, "error": None, "run_id": None}
            threading.Thread(target=self._paper_work,
                             args=(config, data.get("end")), daemon=True).start()
            return PortResult("resource", "lianghua:paper",
                              "urn:lianghua:ui:output:paper.advance:v1", self._paper_state())
        if operation == "cli.predict":
            config = _decode_backtest_config(Path(_text(data, "config")).read_bytes())
            account = json.loads(Path(_text(data, "account")).read_text())
            if not isinstance(config, dict) or {"request", "search", "start", "end"} & set(config):
                raise ValueError("prediction requires a fixed backtest configuration with intervals")
            if not isinstance(config.get("intervals"), list) or not config["intervals"]:
                raise ValueError("prediction requires backtest intervals")
            if not isinstance(account, dict) or set(account) != {"start", "end", "pending", "days"}:
                raise ValueError("account requires start, end, pending and days")
            request = {key: value for key, value in config.items() if key != "intervals"}
            request.update(start=account["start"], end=account["end"])
            parse_backtest_request(request)
            value = self._backtests.handle("predict.run", {"request": request, "account": account})
            return PortResult("resource", "lianghua:cli-predict",
                              "urn:lianghua:ui:output:cli.predict:v1", value)
        if operation == "cli.backtest":
            config = _decode_backtest_config(Path(_text(data, "config")).read_bytes())
            if not isinstance(config, dict) or "request" in config:
                raise ValueError("backtest config must be the request object without request wrapper")
            if "search" in config:
                raise ValueError("cli.backtest compares fixed parameters and does not accept search")
            if {"start", "end", "validation", "out_of_sample"} & set(config):
                raise ValueError("cli.backtest requires intervals and rejects top-level range fields")
            intervals = config.get("intervals")
            if not isinstance(intervals, list) or not intervals:
                raise ValueError("intervals must be a non-empty list")

            batch_id = parse_identity(config.get("run_id", uuid4().hex), "run_id",
                                      limit=IDENTITY_LIMIT - INTERVAL_SUFFIX)
            prepared = []
            common = {key: value for key, value in config.items() if key != "intervals"}
            for index, interval in enumerate(intervals, 1):
                if not isinstance(interval, dict) or set(interval) - {"name", "start", "end"}:
                    raise ValueError(f"interval {index} must contain only name, start and end")
                name = interval.get("name")
                if name is not None and (not isinstance(name, str) or not name.strip()):
                    raise ValueError(f"interval {index} name must be a non-empty string or null")
                run_id = f"{batch_id}-interval-{index:04d}"
                request = {**common, "run_id": run_id,
                           "start": interval.get("start"), "end": interval.get("end")}
                try:
                    parse_backtest_request(request)
                except BacktestError as error:
                    raise BacktestError(
                        error.code,
                        f"interval {index} ({name!r}, {run_id}): {error}",
                    ) from error
                prepared.append((index, name, run_id, request))

            completed = []
            for index, name, run_id, request in prepared:
                try:
                    result = self._backtests.handle("backtest.run", request)
                except Exception as error:
                    if isinstance(error, BacktestError) and error.code == "busy":
                        raise BacktestError(
                            "busy",
                            f"interval {index} ({name!r}, {run_id}): {error}",
                        ) from error
                    failure = BacktestError(
                        "interval_failed",
                        f"interval {index} ({name!r}, {run_id}) failed: {error}",
                    )
                    partial = {"failed": {"index": index, "name": name, "run_id": run_id},
                               "completed": completed}
                    failure.evidence_ref = save_failed_backtest(
                        self._data, batch_id, failure, partial,
                    )
                    raise failure from error
                value = result.data if isinstance(result, PortResult) else result
                completed.append({"index": index, "name": name, "run_id": run_id,
                                  "result": {key:item for key,item in value.items()
                                             if key not in {'trace','trades'}}})
            value = {"run_id": batch_id, "intervals": completed}
            return PortResult(
                "resource", "lianghua:cli-backtest",
                "urn:lianghua:ui:output:cli.backtest:v1", value,
            )
        raise ValueError(f"unsupported command operation: {operation}")


class Protocol:
    """后端唯一入口；每个请求只经过一个已声明的模块端口。"""

    def __init__(self, modules: Modules) -> None:
        self._modules = modules

    async def send(self, request) -> list:
        ui = import_module("frontend.ui-protocol")
        if not isinstance(request, ui.UiRequest):
            return [self._problem(None, "invalid_request", "request must be UiRequest")]
        spec = _DIRECTORY.get(request.operation)
        if spec is None:
            return [self._problem(request.request_id, "unknown_operation", request.operation)]
        expected_schema = f"urn:lianghua:ui:input:{spec.name}:v1"
        if request.schema != expected_schema:
            return [self._problem(request.request_id, "invalid_schema", expected_schema)]
        try:
            value = self._modules.port(spec.port).handle(spec.name, request.data)
            result = value if isinstance(value, PortResult) else PortResult(
                spec.kind, f"lianghua:{spec.output_schema}",
                f"urn:lianghua:ui:output:{spec.name}:v1", value,
            )
            return [ui.UiMessage(
                message_id=uuid4().hex, correlation_id=request.request_id,
                kind=result.kind, type=result.type, schema=result.schema, data=result.data,
                presentation=_presentation(spec, result, ui),
                links=_links(ui, result.links),
                extensions=_extensions(spec, result, request.data),
            )]
        except DataError as error:
            return [self._problem(request.request_id, error.code, str(error))]
        except BacktestError as error:
            return [self._problem(request.request_id, error.code, str(error), error.code == "busy",
                                  getattr(error, "evidence_ref", None))]
        except (TypeError, ValueError) as error:
            return [self._problem(request.request_id, "invalid_input", str(error))]
        except Exception as error:
            return [self._problem(request.request_id, "module_failed", str(error))]

    def start(self) -> None:
        ports = self._ports()
        # Prepare the initial status before dispatching any collection jobs.
        for port in sorted(ports, key=lambda item: item is not self._modules.commands):
            start = getattr(port, "start", None)
            if callable(start):
                start()

    def close(self) -> None:
        """Close every port once; one failure must not strand the others.

        The data port owns the DuckDB lock. If an earlier port raises, skipping
        that close leaves the process holding a lock nobody can release, so a
        graceful stop turns into a forced kill. Collect all failures, finish
        the chain, then report them together.
        """
        errors = []
        for port in reversed(self._ports()):
            close = getattr(port, "close", None)
            if not callable(close):
                continue
            try:
                close()
            except Exception as error:
                errors.append(f'{type(port).__name__}: {type(error).__name__}: {error}')
        if errors:
            raise RuntimeError('; '.join(errors))

    def _ports(self) -> tuple[ModulePort, ...]:
        unique = []
        for port in (
            self._modules.backtests, self._modules.research, self._modules.sources,
            self._modules.data, self._modules.commands, self._modules.radar,
        ):
            if port is not None and all(port is not item for item in unique):
                unique.append(port)
        return tuple(unique)

    @staticmethod
    def _problem(correlation_id: str | None, code: str, detail: str,
                 retryable: bool = False, evidence: str | None = None):
        ui = import_module("frontend.ui-protocol")
        problem = ui.UiProblem(
            type="urn:lianghua:problem:protocol", code=code,
            title="协议请求未完成", detail=detail, retryable=retryable,
            extensions={} if evidence is None else {"x-evidence": {"href": evidence}},
        )
        return ui.UiMessage(
            message_id=uuid4().hex, correlation_id=correlation_id,
            kind="problem", type=problem.type, schema=PROBLEM_SCHEMA, data=problem.to_dict(),
            presentation=ui.Presentation(title="协议请求未完成", role="problem"),
            extensions={"lianghua:code": _json_value(code)},
        )


def _job_view(job: dict | None) -> JsonObject:
    """What a caller polling the job sees; an idle job is a state, not an error."""
    if job is None:
        return {"job_id": None, "run_id": None, "running": False, "status": "idle", "phase": None,
                "trials_done": 0, "trials_total": 0, "started_at": None,
                "finished_at": None, "error": None, "code": None, "result": None}
    return {"job_id": job["job_id"], "run_id": job["run_id"], "running": job["status"] == "running",
            "status": job["status"], "phase": job["phase"],
            "trials_done": job["trials_done"], "trials_total": job["trials_total"],
            "started_at": job["started_at"], "finished_at": job["finished_at"],
            "error": job["error"], "code": job["code"], "result": job["value"]}


def _tracked(updater, job: dict | None):
    """Count finished trials for the reader, without changing the search."""
    if job is None:
        return updater

    def counted(completed):
        job["trials_done"] = len(completed)
        return updater(completed)

    return counted


def _search(data: JsonValue, request: BacktestRequest) -> SearchSpec | None:
    if not isinstance(data, dict) or "search" not in data:
        return None
    value = data["search"]
    if not isinstance(value, dict):
        raise BacktestError("invalid_search", "search must be an object")
    allowed = {"updater", "max_trials", "metric", "direction"}
    unknown = set(value) - allowed
    if unknown:
        raise BacktestError("invalid_search", f"unsupported search fields: {', '.join(sorted(unknown))}")
    required = {"updater", "max_trials", "metric", "direction"}
    if not required <= set(value):
        raise BacktestError("invalid_search", "search requires updater, max_trials, metric and direction")
    max_trials = value["max_trials"]
    if type(max_trials) is not int or max_trials < 1:
        raise BacktestError("invalid_search", "max_trials must be a positive integer")
    metric = value["metric"]
    if not isinstance(metric, str) or not metric.strip():
        raise BacktestError("invalid_search", "metric must be a non-empty string")
    direction = value["direction"]
    if not isinstance(direction, str) or direction not in {"max", "min"}:
        raise BacktestError("invalid_search", "direction must be max or min")
    updater = _updater(value["updater"])
    declaration = {
        "updater": value["updater"], "max_trials": max_trials,
        "metric": metric, "direction": direction,
    }
    return SearchSpec(updater, max_trials, metric, direction, declaration)


def _updater(data: JsonValue):
    if not isinstance(data, dict) or set(data) != {"module", "method", "params"}:
        raise BacktestError("invalid_search", "updater must contain module, method and params")
    name = data["module"]
    method = data["method"]
    params = data["params"]
    if not isinstance(name, str) or name.count(":") != 1:
        raise BacktestError("invalid_search", "updater module must use module:Class")
    module_name, class_name = name.split(":")
    if (module_name != "core.calculation" and not module_name.startswith("plugins.")):
        raise BacktestError("invalid_search", "updater module must be a local core or plugin module")
    if (not module_name or any(part.startswith("_") for part in module_name.split("."))
            or not class_name or class_name.startswith("_")
            or not isinstance(method, str) or not method or method.startswith("_")
            or not isinstance(params, dict)):
        raise BacktestError("invalid_search", "invalid updater declaration")
    root = Path(__file__).resolve().parent
    try:
        module = import_module(module_name)
    except (ImportError, AttributeError) as error:
        raise BacktestError("invalid_search", "updater module is not available locally") from error
    location = getattr(module, "__file__", None)
    if (location is None or not Path(location).resolve().is_file()
            or not Path(location).resolve().is_relative_to(root)):
        raise BacktestError("invalid_search", "updater module is not a local module")
    try:
        owner = getattr(module, class_name)
        if not isinstance(owner, type):
            raise TypeError("updater target must be a class")
        descriptor = getattr_static(owner, method)
        if not isinstance(descriptor, (staticmethod, classmethod)):
            raise TypeError("updater method must be staticmethod or classmethod")
        target = getattr(owner, method)
        if not callable(target):
            raise TypeError("updater method must be callable")
        signature(target).bind((), **params)
    except (AttributeError, TypeError, ValueError) as error:
        raise BacktestError("invalid_search", str(error)) from error
    return partial(target, **dict(params))


def _query(request: BacktestRequest, requirements) -> DataQuery:
    required = tuple(requirements.fields)
    fields = required if not request.fields else tuple(request.fields)
    if not set(required) <= set(fields):
        raise BacktestError("invalid_query", "custom fields omit strategy requirements")
    fields = required_fields(fields)
    history = requirements.history_bars if request.history == 0 else request.history
    if history < requirements.history_bars:
        raise BacktestError("invalid_query", "custom history is shorter than strategy requirements")
    return DataQuery(
        dataset=request.dataset_id, start=request.start.date(), end=request.end.date(),
        fields=fields, history=history, price_basis=request.price_basis,
        as_of=request.as_of, universe="dataset", frequency=requirements.frequency,
        market=request.market,
        tax=(request.settlement_parameters or {}).get("execution", {}).get("tax", {}).get("model",
            "none" if request.settlement_parameters.get('accounting') == 'research' else "fifo"),
        accounting=request.settlement_parameters.get('accounting','account'),
    )


def _load_registered_strategy(name, parameters):
    from strategy import load_strategy
    if "." not in name:
        name = "plugins.strategies." + name
    return load_strategy(name, parameters)


def _result_data(result: BacktestResponse, request: BacktestRequest | None = None, benchmarks=None) -> JsonObject:
    value = {
        "id": result.run_id, "run_id": result.run_id, "strategy_id": result.strategy_id, "dataset_id": result.dataset_id,
        "first_at": result.first_at.isoformat(), "last_at": result.last_at.isoformat(),
        "steps": result.steps, "fills": result.fills, "final_cash": str(result.final_cash),
        "final_equity": str(result.final_equity),
        "positions": {symbol: str(quantity) for symbol, quantity in result.positions.items()},
        "pending_orders": result.pending_orders,
        "metrics": dict(result.metrics),
    }
    benchmark = None
    if request is not None and request.benchmark_id is not None:
        if benchmarks is None:
            raise BacktestError("benchmark_unavailable", "benchmark service is not configured")
        if result.account_result is None:
            raise BacktestError("benchmark_unavailable", "benchmark requires account observations")
        actual = tuple(point.day for point in result.account_result.equity
                       if point.day >= result.first_at.date() and point.day <= result.last_at.date())
        if not actual:
            raise BacktestError("benchmark_unavailable", "account has no benchmark comparison dates")
        start, end = actual[0].isoformat(), actual[-1].isoformat()
        series = benchmarks.series(request.benchmark_id, start, end,
                                   dates=tuple(day.isoformat() for day in actual))
        if series.get("return_type") not in {"price", "total"}:
            raise BacktestError("benchmark_invalid", "benchmark return type must be price or total")
        base = float(series["points"][0]["close"])
        values = []
        for point in series["points"]:
            close = float(point["close"])
            values.append({**point, "normalized": close / base, "return": close / base - 1.0})
        benchmark = {
            "id": series["id"], "snapshot_id": series["snapshot_id"],
            "data_hash": series["snapshot_id"], "start": start, "end": end,
            "return_type": series["return_type"], "points": values,
            **{key: series[key] for key in ("currency", "quote_currency", "source_hashes", "alignment") if key in series},
        }
    if request is not None:
        if result.dataset is None:
            raise BacktestError("run_failed", "result dataset is required for effective config")
        provenance = result.dataset.provenance
        if "effective_config" not in provenance or "config_hash" not in provenance:
            raise BacktestError("run_failed", "prepared config evidence is missing")
        effective_config = dict(provenance["effective_config"])
        value.update({
            "parameters": effective_config["params"],
            "effective_config": effective_config,
            "config_hash": provenance["config_hash"],
        })
        if benchmark is not None:
            value["benchmark"] = benchmark
    if result.account_result is None:
        return value
    points = [(point.day, float(point.equity)) for point in result.account_result.equity
              if point.day >= result.first_at.date()]
    value.update({
        "equity": [{"at": day.isoformat(), "equity": equity} for day, equity in points],
        "trades": _json_value(result.account_result.fills),
        "trades_total": len(result.account_result.fills),
        "trace": _json_value(result.account_result),
        "provenance": _json_value(result.dataset.provenance),
        "scope": _json_value(result.dataset.scope),
    })
    value.update(_json_value(result.dataset.provenance))
    if benchmark is not None:
        value["provenance"] = {
            **value["provenance"],
            "benchmark": {
                key: benchmark[key]
                for key in ("id", "snapshot_id", "data_hash", "start", "end", "return_type")
            },
        }
    return value
