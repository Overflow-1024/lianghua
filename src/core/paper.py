"""模拟实盘账本：一个冻结的方法，从开户那天起每个交易日一行，只追加，不覆写。

为什么需要一个单独的模块：回测每跑一次就重写一条净值曲线，而"未来到底赚不赚"
的问题只能由一段**不可能被重新拟合**的记录回答。所以这里只做三件事——
读账本、追加今天、给出今天赚了多少。选方法、调参数、换策略都不属于这里：
账本一旦开户，方法就冻结，任何一次改动都必须开新账本（新的`created_at`）。

账本的第一行就是开户那天，权益等于配置里的初始资金：开户前没有任何一天属于
这段记录。把冻结前回放的净值当作"实盘历史"是另一种曲线拟合——图上有 120 个点，
但没有一天是用真金白银按当时的信息承担过风险的。
"""

from __future__ import annotations

import json
import re
from datetime import date, datetime, timezone
from math import isfinite
from pathlib import Path
from tempfile import NamedTemporaryFile

LEDGER = Path("data") / "paper" / "ledger.json"

_ST_NAME_RE = re.compile(r"(?:^s?\*?(?:st|pt)|^退市|退$)", re.IGNORECASE)


def is_st_name(name: str | None) -> bool:
    """Return True when an A-share security name carries an ST/PT or delisting risk tag."""
    if not isinstance(name, str):
        return False
    compact = "".join(name.split())
    return bool(compact) and bool(_ST_NAME_RE.search(compact))


def path(root: Path) -> Path:
    return Path(root) / LEDGER


def _read(root: Path) -> dict | None:
    target = path(root)
    if not target.exists():
        return None
    document = json.loads(target.read_text(encoding="utf-8"))
    if not isinstance(document, dict) or not isinstance(document.get("rows"), list):
        raise ValueError("paper ledger is malformed: rows must be a list")
    return document


def _write(root: Path, document: dict) -> None:
    document["updated_at"] = datetime.now(timezone.utc).isoformat()
    target = path(root)
    target.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(mode="w", encoding="utf-8", dir=target.parent, delete=False) as stream:
        temp = Path(stream.name)
        try:
            json.dump(document, stream, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
            stream.flush()
            temp.replace(target)
        finally:
            temp.unlink(missing_ok=True)


def _day(value: str) -> str:
    return value[:10]


def _states(initial_cash: float, opening: str, trades: list[dict],
            days: list[str]) -> dict[str, dict]:
    """从成交流水推出每个交易日收盘的现金与持仓。

    成交是唯一的事实来源：买入花掉的现金等于成交额加三项费用，卖出收回的现金
    等于成交额减三项费用。持仓由同一批成交累加，所以现金与持仓永远和成交自洽
    ——这正是将来接券商时需要交给对方的那份对账单，不必为此另建一套账。
    """
    filled: dict[str, list[dict]] = {}
    for trade in trades:
        day = _day(str(trade.get("trade_date") or ""))
        if day:
            filled.setdefault(day, []).append(trade)
    cash = float(initial_cash)
    held: dict[str, int] = {}
    states: dict[str, dict] = {}
    for day in sorted(days):
        for trade in filled.get(day, ()):
            shares = int(trade.get("shares") or 0)
            gross = float(trade.get("gross_amount") or 0)
            fees = sum(float(trade.get(key) or 0)
                       for key in ("commission", "stamp_duty", "transfer_fee"))
            if str(trade.get("side")) == "sell":
                cash += gross - fees
                held[trade["symbol"]] = held.get(trade["symbol"], 0) - shares
            else:
                cash -= gross + fees
                held[trade["symbol"]] = held.get(trade["symbol"], 0) + shares
            if not held[trade["symbol"]]:
                held.pop(trade["symbol"])
        states[day] = {"cash": cash, "positions": dict(held)}
    return states


def _summary(document: dict) -> dict:
    rows = document["rows"]
    today = rows[-1] if rows else None
    previous = rows[-2] if len(rows) > 1 else None
    baseline = rows[0]["equity"] if rows else None
    change = None if today is None or previous is None else today["equity"] - previous["equity"]
    return {
        "config": document.get("config"),
        "strategy": document.get("strategy"),
        "created_at": document.get("created_at"),
        "paper_start": document.get("paper_start"),
        "initial_cash": document.get("initial_cash"),
        "baseline": baseline,
        "rows": rows,
        "plan": document.get("plan"),
        "session": document.get("session"),
        "today": None if today is None else {
            "at": today["at"], "equity": today["equity"], "run_id": today.get("run_id"),
            "trades": list(today.get("trades") or ()),
            "cash": today.get("cash"), "positions": dict(today.get("positions") or {}),
        },
        "previous": None if previous is None else {"at": previous["at"], "equity": previous["equity"]},
        "change": change,
        "change_pct": None if change is None or not previous["equity"] else change / previous["equity"],
        "since_start_pct": None if not baseline else today["equity"] / baseline - 1.0,
        "days": len(rows),
    }


def report(root: Path) -> dict:
    """账本的当前状态；还没开户时返回一份空账本，而不是报错。"""
    document = _read(root)
    if document is None:
        return {"config": None, "strategy": None, "created_at": None, "paper_start": None,
                "initial_cash": None, "baseline": None, "rows": [], "today": None, "plan": None,
                "session": None, "previous": None, "change": None, "change_pct": None,
                "since_start_pct": None, "days": 0}
    return _summary(document)


def record(root: Path, *, config: str, strategy: str, start: str, run_id: str, last_at: str,
           final_equity: float, equity: list[dict], initial_cash: float | None = None,
           trades: list[dict] | None = None, plan: dict | None = None) -> dict:
    """把一次回放里 ``start`` 之后（含）的每一天写进账本；同一天不写第二行。

    ``start`` 是这段记录的起点，也是回放的起点：开户时它就是今天，所以第一天
    的权益等于初始资金，第一天买入的股票才真正被记在这本账上。之后每天用同一
    个起点重放一次，缺哪一天补哪一天——漏跑一天不会在图上留下一个空洞，因为
    下一天的重放会把它按当时的行情补上。

    ``trades`` 是这次回放成交的完整流水；它按 ``trade_date`` 归到当天的行，
    现金与持仓由它重算，所以每行同时回答"那天做了什么"和"收盘还剩多少现金、
    拿着什么"。``plan`` 是决策日收盘后算出的下一交易日委托：它属于账本的当前
    状态，不属于某一天的历史，所以只保留最新一份。
    """
    value = float(final_equity)
    if not isfinite(value) or value <= 0:
        raise ValueError("paper ledger requires a finite positive final equity")
    at = _day(last_at)
    opening = _day(start)
    day_trades: dict[str, list[dict]] = {}
    for trade in trades or ():
        trade_day = _day(str(trade.get("trade_date") or ""))
        if trade_day:
            day_trades.setdefault(trade_day, []).append(dict(trade))
    document = _read(root)
    if document is None:
        document = {"config": config, "strategy": strategy,
                    "created_at": datetime.now(timezone.utc).isoformat(),
                    "paper_start": opening, "initial_cash": initial_cash,
                    "rows": [], "version": 2}
    elif document.get("config") != config:
        raise ValueError(f"paper ledger already frozen on {document.get('config')}; "
                         "freeze a new method by using a new ledger")
    rows = document["rows"]
    if any(row["at"] == at for row in rows):
        if plan is not None:
            document["plan"] = plan
            _write(root, document)
        return _summary(document)
    seen = {row["at"] for row in rows}
    if rows and at < rows[-1]["at"]:
        raise ValueError(f"paper ledger is append-only: {at} precedes {rows[-1]['at']}")
    days = [opening]
    for point in equity:
        days.append(_day(str(point["at"])))
    opening_cash = float(initial_cash) if initial_cash is not None else value
    states = _states(opening_cash, opening, list(trades or ()), sorted(set(days)))
    for point in equity:
        day = _day(str(point["at"]))
        if day < opening or day in seen:
            continue
        equity_value = float(point["equity"])
        if not isfinite(equity_value) or equity_value <= 0:
            continue
        state = states.get(day) or {"cash": opening_cash, "positions": {}}
        row = {"at": day, "equity": equity_value, "cash": state["cash"],
               "positions": state["positions"], "run_id": run_id if day == at else None}
        if day_trades.get(day):
            row["trades"] = day_trades[day]
        rows.append(row)
        seen.add(day)
    if at not in seen:
        state = states.get(at) or {"cash": opening_cash, "positions": {}}
        row = {"at": at, "equity": value, "cash": state["cash"],
               "positions": state["positions"], "run_id": run_id}
        if day_trades.get(at):
            row["trades"] = day_trades[at]
        rows.append(row)
    document.pop("plan", None)
    document["rows"] = sorted(rows, key=lambda row: row["at"])
    if plan is not None:
        document["plan"] = plan
    _write(root, document)
    return _summary(document)


def save_plan(root: Path, plan: dict) -> None:
    document = _read(root)
    if not document or plan["as_of"] != document["rows"][-1]["at"]:
        raise ValueError("plan date differs from the latest account")
    document["plan"] = plan
    _write(root, document)


def append_close(root, row, plan):
    document = _read(root)
    if not document:
        raise ValueError("close differs from the saved order session")
    session = document.get("session")
    from_session = (isinstance(session, dict) and session.get("at") == row["at"]
                    and session.get("executed_plan") == plan)
    from_plan = document.get("plan") == plan
    if ((not from_plan and not from_session) or plan["next_session"] != row["at"]
            or document["rows"][-1]["at"] != plan["as_of"]):
        raise ValueError("close differs from the saved order session")
    if from_plan:
        document.pop("plan", None)
    if from_session:
        document.pop("session", None)
    document["rows"].append({**row, "executed_plan": plan})
    _write(root, document)


def execute_open_quotes(
    root: Path,
    *,
    rules,
    limits,
    liquidity_as_of: date,
    amount20: dict[str, object],
    volume20: dict[str, object],
    quotes: dict[str, dict],
    now: datetime | None = None,
    exclude_st: bool = False,
) -> dict:
    """Execute saved pre-market orders at/after 09:30 using live opening quotes.

    Reuses the exact same AccountExecutionSession / TradeRules fill math as
    end-of-day settlement so morning fills and EOD reconciliation stay consistent.
    """
    from decimal import Decimal
    from zoneinfo import ZoneInfo
    from core.calculation import AccountExecutionSession, AccountLedger, OpeningRiskSnapshot, PositionLot
    from protocol import Bar, Order, Side, _json_value

    document = _read(root)
    if not document or not document.get("rows"):
        raise ValueError("paper ledger has not been opened")
    plan = document.get("plan")
    if not plan:
        session = document.get("session")
        if isinstance(session, dict):
            return _summary(document)
        raise ValueError("no saved plan to execute")
    prev_row = document["rows"][-1]
    if plan["as_of"] != prev_row["at"]:
        raise ValueError("plan date differs from the latest account")
    day = str(plan["next_session"])
    existing = document.get("session")
    if isinstance(existing, dict) and existing.get("at") == day:
        return _summary(document)

    zone = ZoneInfo("Asia/Shanghai")
    current_now = datetime.now(zone) if now is None else (now.astimezone(zone) if now.tzinfo else now.replace(tzinfo=zone))
    open_at = datetime.fromisoformat(day + "T09:30:00").replace(tzinfo=zone)
    if current_now < open_at:
        raise ValueError("market has not opened yet")
    created = datetime.fromisoformat(str(plan["created_at"]))
    if created.tzinfo is None:
        created = created.replace(tzinfo=zone)
    if created >= datetime.fromisoformat(day + "T09:25:00").replace(tzinfo=zone):
        raise ValueError("orders must be saved before the session opens")

    trade_day = date.fromisoformat(day)
    signal_day = date.fromisoformat(str(plan["as_of"]))
    prev_cash = Decimal(str(prev_row["cash"]))
    prev_positions = {str(k): int(v) for k, v in (prev_row.get("positions") or {}).items() if int(v) > 0}
    orders = list(plan.get("orders") or ())
    needed = sorted({str(o["symbol"]) for o in orders} | set(prev_positions))

    bars: dict[str, Bar] = {}
    prev_closes: dict[str, float] = {}
    open_marks: dict[str, Decimal] = {}
    for symbol in needed:
        q = quotes.get(symbol)
        if not isinstance(q, dict) or q.get("date") != day or str(q.get("time") or "") < "09:25:00":
            raise ValueError(f"missing opening quote for {symbol} on {day}")
        prev_px = float(q["previous_close"])
        open_px = float(q["open"])
        price = float(q["price"])
        vol = float(q["volume"])
        amt = float(q["amount"])
        if prev_px <= 0:
            raise ValueError(f"invalid previous close for {symbol}")
        prev_closes[symbol] = prev_px
        if open_px > 0 and vol > 0:
            high_px = max(float(q.get("high") or open_px), open_px, price)
            low_raw = float(q.get("low") or open_px)
            low_px = min(low_raw, open_px, price) if low_raw > 0 else min(open_px, price)
            bars[symbol] = Bar(symbol, trade_day, open_px, high_px, low_px, price if price > 0 else open_px, vol, amt)
            open_marks[symbol] = Decimal(str(open_px))
        else:
            # Suspended security: keep positive reference price so TradeRules rejects cleanly with suspended_or_zero_volume.
            bars[symbol] = Bar(symbol, trade_day, prev_px, prev_px, prev_px, prev_px, 0.0, 0.0)
            open_marks[symbol] = Decimal(str(prev_px))

    trades: list[dict] = []
    cancelled: list[dict] = []
    cost_basis: dict[str, float] = {sym: prev_closes[sym] for sym in prev_positions}
    executable_orders: list[dict] = []
    for order in orders:
        sym = str(order["symbol"])
        side = str(order["side"])
        if exclude_st and side == "buy" and is_st_name((quotes.get(sym) or {}).get("name")):
            cancelled.append({
                "symbol": sym, "side": side,
                "shares": int(order["shares"]),
                "reason": "st_risk_warning",
            })
            continue
        executable_orders.append(order)
    if executable_orders:
        initial = Decimal(str(document.get("initial_cash") or prev_row["equity"]))
        account = AccountLedger(initial)
        account._cash = prev_cash
        account._lots = tuple(
            PositionLot(f"carry:{sym}", sym, signal_day, trade_day, shares, Decimal(str(prev_closes[sym])) * shares)
            for sym, shares in sorted(prev_positions.items())
        )
        session_exec = AccountExecutionSession(account, rules)
        for index, order in enumerate(executable_orders):
            session_exec.submit(Order(
                f"{day}-{index}", str(order["symbol"]), Side(str(order["side"])),
                int(order["shares"]), signal_day, trade_day, "paper",
            ))
        dec_amount20 = {sym: Decimal(str(amount20[sym])) for sym in needed if sym in amount20}
        dec_volume20 = {sym: Decimal(str(volume20[sym])) for sym in needed if sym in volume20}
        risk = OpeningRiskSnapshot(liquidity_as_of, open_marks, dec_amount20, Decimal(0), Decimal(0), limits)
        fills = session_exec.execute_open(trade_day, bars, prev_closes, risk=risk, volume20=dec_volume20)
        reasons = {f.order_id: f.reason for f in fills if f.reason}
        for pending in session_exec.pending:
            cancelled.append({
                "symbol": pending.symbol, "side": pending.side.value,
                "shares": pending.requested_shares,
                "reason": reasons.get(pending.order_id) or "session_ended",
            })
            session_exec.cancel(pending.order_id, trade_day, "session_ended")
        post_cash = float(account.cash)
        post_positions: dict[str, int] = {}
        lot_cost_sum: dict[str, Decimal] = {}
        for lot in account.lots:
            if lot.shares > 0:
                post_positions[lot.symbol] = post_positions.get(lot.symbol, 0) + int(lot.shares)
                lot_cost_sum[lot.symbol] = lot_cost_sum.get(lot.symbol, Decimal(0)) + lot.cost
        cost_basis = {
            sym: float(lot_cost_sum[sym] / shares)
            for sym, shares in post_positions.items() if shares > 0
        }
        trades = [_json_value(f) for f in fills if f.status == "filled"]
    else:
        post_cash = float(prev_cash)
        post_positions = dict(prev_positions)

    executed_plan = document.pop("plan")
    document["session"] = {
        "at": day,
        "executed_at": current_now.isoformat(),
        "source": "sina_quotes",
        "cash": post_cash,
        "positions": post_positions,
        "cost_basis": cost_basis,
        "trades": trades,
        "cancelled": cancelled,
        "executed_plan": executed_plan,
        "open_marks": {sym: float(open_marks[sym]) for sym in needed},
    }
    _write(root, document)
    return _summary(document)


def mark_live(report: dict, quotes: dict[str, dict], *, now: datetime | None = None) -> dict | None:
    """Compute read-only real-time intraday valuation without touching the ledger."""
    from zoneinfo import ZoneInfo

    if not report or not report.get("rows"):
        return None
    session = report.get("session")
    today_row = report.get("today")
    if isinstance(session, dict):
        day = str(session["at"])
        cash = float(session["cash"])
        positions = {str(k): int(v) for k, v in (session.get("positions") or {}).items() if int(v) > 0}
        cost_basis = session.get("cost_basis") or {}
        open_marks = session.get("open_marks") or {}
        prev_equity = float(today_row["equity"]) if today_row else float(report.get("initial_cash") or 0)
    elif today_row and (today_row.get("positions") or {}):
        # No morning plan executed yet, but holdings exist and live quotes are newer than last close.
        positions = {str(k): int(v) for k, v in (today_row.get("positions") or {}).items() if int(v) > 0}
        if not positions:
            return None
        quote_dates = {str(q.get("date") or "") for sym in positions if (q := quotes.get(sym))}
        if not quote_dates or max(quote_dates) <= str(today_row["at"]):
            return None
        day = max(quote_dates)
        cash = float(today_row.get("cash") or 0)
        cost_basis = {}
        open_marks = {}
        prev_equity = float(today_row["equity"])
    else:
        return None

    marks: dict[str, dict] = {}
    market_value = 0.0
    quote_times: list[str] = []
    for sym, shares in sorted(positions.items()):
        q = quotes.get(sym)
        if isinstance(q, dict) and float(q.get("price") or 0) > 0:
            price = float(q["price"])
            open_px = float(q.get("open") or open_marks.get(sym) or price)
            prev_px = float(q.get("previous_close") or price)
            name = str(q.get("name") or "")
            data_at = str(q.get("data_at") or "")
            if data_at:
                quote_times.append(data_at)
        else:
            price = float(open_marks.get(sym) or cost_basis.get(sym) or 0)
            open_px = price
            prev_px = price
            name = ""
            data_at = ""
        cost = float(cost_basis.get(sym) or open_px or price)
        mv = shares * price
        market_value += mv
        pnl = (price - cost) * shares if cost > 0 else 0.0
        pnl_pct = (price / cost - 1.0) if cost > 0 else None
        day_chg = (price / prev_px - 1.0) if prev_px > 0 else None
        marks[sym] = {
            "name": name, "shares": shares, "cost": cost, "open": open_px,
            "previous_close": prev_px, "price": price, "market_value": mv,
            "pnl": pnl, "pnl_pct": pnl_pct, "change_pct": day_chg, "data_at": data_at,
        }

    equity = cash + market_value
    change = equity - prev_equity if prev_equity > 0 else 0.0
    change_pct = (change / prev_equity) if prev_equity > 0 else None
    baseline = float(report.get("baseline") or prev_equity or 0)
    since_start_pct = (equity / baseline - 1.0) if baseline > 0 else None
    zone = ZoneInfo("Asia/Shanghai")
    current_now = datetime.now(zone) if now is None else (now.astimezone(zone) if now.tzinfo else now.replace(tzinfo=zone))
    hm = current_now.strftime("%H:%M")
    phase = "post_close" if hm >= "15:00" else "lunch" if "11:30" <= hm < "13:00" else "trading"
    return {
        "at": day,
        "quote_at": max(quote_times) if quote_times else current_now.isoformat(),
        "phase": phase,
        "cash": cash,
        "market_value": market_value,
        "equity": equity,
        "positions": positions,
        "change": change,
        "change_pct": change_pct,
        "since_start_pct": since_start_pct,
        "marks": marks,
    }


def settle(dataset, settlement, rows, plan, end):
    """Restore the account from dated instructions, checking every saved close."""
    from protocol import Order, Side, _json_value
    from zoneinfo import ZoneInfo
    prior = {row["at"]: row for row in rows}
    plans = {row["at"]: row["executed_plan"] for row in rows if "executed_plan" in row}
    plans[end] = plan
    latest = None
    for record, following in zip(dataset.records, dataset.calendar[1:], strict=True):
        day = record.trade_date.isoformat()
        if day < rows[0]["at"]:
            continue
        instruction = plans.get(day)
        if instruction is not None:
            signal = date.fromisoformat(instruction["as_of"])
            created = datetime.fromisoformat(instruction["created_at"])
            zone = ZoneInfo("Asia/Shanghai")
            if created.tzinfo is None:
                created = created.replace(tzinfo=zone)
            if (instruction["next_session"] != day or signal >= record.trade_date
                    or created >= datetime.fromisoformat(day + "T09:25:00").replace(tzinfo=zone)):
                raise ValueError("orders must be saved before the session opens")
            for index, order in enumerate(instruction["orders"]):
                settlement.execution.submit(Order(f"{day}-{index}", order["symbol"],
                    Side(order["side"]), order["shares"], signal, record.trade_date, "paper"))
        _, state = settlement.apply(record, following)
        fills = [f for f in settlement.execution.fills if f.trade_date == record.trade_date]
        cancelled = []
        reasons = {f.order_id: f.reason for f in fills if f.reason}
        for order in settlement.execution.pending:
            cancelled.append({"symbol": order.symbol, "side": order.side.value,
                              "shares": order.requested_shares, "reason": reasons.get(order.order_id) or "session_ended"})
            settlement.execution.cancel(order.order_id, record.trade_date, "session_ended")
        settlement.plan(None, "paper")
        latest = {"at": day, "cash": float(state.cash), "equity": float(state.equity),
                  "positions": {k: int(v) for k, v in state.positions.items()},
                  "trades": [_json_value(f) for f in fills if f.status == "filled"]}
        if cancelled:
            latest["cancelled"] = cancelled
        if day != end and (day not in prior or any(prior[day].get(k) != latest[k]
                for k in ("cash", "equity", "positions"))):
            raise ValueError(f"saved account differs on {day}")
    if latest is None or latest["at"] != end:
        raise ValueError("missing closing market data")
    return latest


def today() -> date:
    return datetime.now(timezone.utc).date()


def accounts(root: Path, days: list[str]) -> dict[str, dict]:
    """账本在每一个指定日期收盘时的账户状态。

    ``predict`` 要求决策日之前每一天都有一份真实账户，而账本是从开户那天开始
    记的：更早的日子账户还不存在，它当然也没有持仓、没有花掉一分钱。所以早于
    开户日的日期一律返回开户时的状态，这不是填补，是"那时账户确实是空的"。
    """
    document = _read(root)
    if document is None:
        raise ValueError("paper ledger has not been opened")
    opening = _day(str(document["paper_start"]))
    cash = float(document.get("initial_cash") or 0)
    if cash <= 0:
        raise ValueError("paper ledger has no opening cash")
    known = {row["at"]: row for row in document["rows"] if row.get("cash") is not None}
    states: dict[str, dict] = {}
    for day in days:
        if day in known:
            row = known[day]
            states[day] = {"cash": float(row["cash"]),
                           "equity": float(row["equity"]),
                           "positions": dict(row.get("positions") or {})}
        elif day < opening:
            states[day] = {"cash": cash, "equity": cash, "positions": {}}
        else:
            raise ValueError(f"paper ledger is missing the account for {day}")
    return states
