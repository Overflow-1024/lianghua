"""账本只记开户之后的日子，且只追加；这两条是"实盘"两个字的全部含义。"""

import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from core import paper


def points(*rows):
    return [{"at": at, "equity": equity} for at, equity in rows]


class PaperLedgerTest(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.root = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def record(self, **overrides):
        values = {"config": "a.json", "strategy": "s", "start": "2026-12-02",
                  "run_id": "r1", "last_at": "2026-12-02", "final_equity": 1_000_000.0,
                  "equity": points(("2026-12-02", 1_000_000.0)), "initial_cash": 1_000_000.0}
        values.update(overrides)
        return paper.record(self.root, **values)

    def test_opening_day_is_the_first_row(self):
        report = self.record()
        self.assertEqual(report["paper_start"], "2026-12-02")
        self.assertEqual([row["at"] for row in report["rows"]], ["2026-12-02"])
        self.assertEqual(report["baseline"], 1_000_000.0)
        self.assertIsNone(report["change"])

    def test_days_before_opening_are_never_written(self):
        report = self.record(equity=points(("2026-11-30", 900_000.0),
                                           ("2026-12-01", 950_000.0),
                                           ("2026-12-02", 1_000_000.0)))
        self.assertEqual([row["at"] for row in report["rows"]], ["2026-12-02"])

    def test_missed_sessions_are_filled_from_the_next_replay(self):
        self.record()
        report = self.record(last_at="2026-12-04", final_equity=1_030_000.0,
                             equity=points(("2026-12-02", 1_000_000.0),
                                           ("2026-12-03", 1_010_000.0),
                                           ("2026-12-04", 1_030_000.0)))
        self.assertEqual([row["at"] for row in report["rows"]],
                         ["2026-12-02", "2026-12-03", "2026-12-04"])
        # 12-02 was already recorded and keeps its first value.
        self.assertEqual(report["rows"][0]["equity"], 1_000_000.0)
        self.assertEqual(report["change_pct"], (1_030_000.0 - 1_010_000.0) / 1_010_000.0)

    def test_same_day_twice_writes_one_row(self):
        self.record()
        report = self.record(final_equity=1_050_000.0,
                             equity=points(("2026-12-02", 1_050_000.0)))
        self.assertEqual(len(report["rows"]), 1)
        self.assertEqual(report["rows"][0]["equity"], 1_000_000.0)

    def test_a_past_day_cannot_be_inserted(self):
        self.record(last_at="2026-12-04", final_equity=1_030_000.0,
                    equity=points(("2026-12-02", 1_000_000.0), ("2026-12-04", 1_030_000.0)))
        with self.assertRaises(ValueError):
            self.record(last_at="2026-12-03", final_equity=1_010_000.0,
                        equity=points(("2026-12-03", 1_010_000.0)))

    def test_a_frozen_method_cannot_be_swapped(self):
        self.record()
        with self.assertRaises(ValueError):
            self.record(config="b.json")

    def test_an_empty_ledger_reads_instead_of_raising(self):
        report = paper.report(self.root)
        self.assertEqual(report["rows"], [])
        self.assertEqual(report["days"], 0)
        self.assertFalse((self.root / paper.LEDGER).exists())

    def test_the_file_records_the_opening_cash(self):
        self.record()
        document = json.loads((self.root / paper.LEDGER).read_text(encoding="utf-8"))
        self.assertEqual(document["initial_cash"], 1_000_000.0)
        self.assertEqual(document["paper_start"], "2026-12-02")

    def test_trades_land_on_the_day_they_settled(self):
        report = self.record(trades=[
            {"trade_date": "2026-12-02", "symbol": "sh.600000", "side": "buy",
             "shares": 100, "price": 10.0, "gross_amount": 1000.0},
            {"trade_date": "2026-12-01", "symbol": "sh.600000", "side": "buy",
             "shares": 100, "price": 9.0, "gross_amount": 900.0},
        ])
        # A trade settled before opening is not part of this book.
        self.assertEqual([t["symbol"] for t in report["today"]["trades"]], ["sh.600000"])
        self.assertEqual(report["rows"][0]["trades"][0]["shares"], 100)

    def test_replay_does_not_duplicate_todays_trades(self):
        self.record(trades=[{"trade_date": "2026-12-02", "symbol": "sh.600000",
                             "side": "buy", "shares": 100, "price": 10.0,
                             "gross_amount": 1000.0}])
        report = self.record(final_equity=1_050_000.0,
                             equity=points(("2026-12-02", 1_050_000.0)),
                             trades=[{"trade_date": "2026-12-02", "symbol": "sh.600000",
                                      "side": "buy", "shares": 100, "price": 10.0,
                                      "gross_amount": 1000.0}])
        self.assertEqual(len(report["rows"]), 1)
        self.assertEqual(len(report["today"]["trades"]), 1)

    def test_cash_and_positions_come_from_the_fills(self):
        report = self.record(trades=[
            {"trade_date": "2026-12-02", "symbol": "sh.600000", "side": "buy",
             "shares": 100, "price": 10.0, "gross_amount": 1000.0,
             "commission": 5.0, "stamp_duty": 0.0, "transfer_fee": 0.1},
        ])
        row = report["rows"][0]
        self.assertAlmostEqual(row["cash"], 1_000_000.0 - 1000.0 - 5.1)
        self.assertEqual(row["positions"], {"sh.600000": 100})

    def test_a_sale_returns_the_proceeds_after_fees(self):
        report = self.record(trades=[
            {"trade_date": "2026-12-02", "symbol": "sh.600000", "side": "buy",
             "shares": 100, "price": 10.0, "gross_amount": 1000.0},
            {"trade_date": "2026-12-02", "symbol": "sh.600000", "side": "sell",
             "shares": 100, "price": 11.0, "gross_amount": 1100.0,
             "stamp_duty": 1.0},
        ])
        row = report["rows"][0]
        self.assertAlmostEqual(row["cash"], 1_000_000.0 - 1000.0 + 1100.0 - 1.0)
        self.assertEqual(row["positions"], {})

    def test_days_before_opening_get_the_opening_account(self):
        self.record(trades=[{"trade_date": "2026-12-02", "symbol": "sh.600000",
                             "side": "buy", "shares": 100, "price": 10.0,
                             "gross_amount": 1000.0}])
        account = paper.accounts(self.root, ["2026-11-30", "2026-12-02"])
        # Before the book opened the account did not exist, so it held nothing.
        self.assertEqual(account["2026-11-30"]["positions"], {})
        self.assertEqual(account["2026-11-30"]["cash"], 1_000_000.0)
        self.assertEqual(account["2026-12-02"]["positions"], {"sh.600000": 100})

    def test_saved_order_is_filled_once_at_the_next_open(self):
        from types import SimpleNamespace
        from tests.fee_fixture import settlement
        from tests.settlement_fixture import SettlementFixture
        case = SettlementFixture()
        data = SimpleNamespace(records=case.inputs()[:2], calendar=case.calendar[:3])
        days = [d.isoformat() for d in data.calendar]
        rows = [{"at": days[0], "cash": 100000, "equity": 100000, "positions": {}}]
        plan = {"as_of": days[0], "created_at": days[0] + "T18:00:00+08:00",
                "next_session": days[1], "orders": []}
        flat = paper.settle(data, settlement(100000), rows, plan, days[1])
        self.assertEqual((flat["equity"], flat["trades"]), (100000, []))
        plan["orders"] = [{"symbol": "000001", "shares": 100, "side": "buy"}]
        bought = paper.settle(data, settlement(100000), rows, plan, days[1])
        self.assertEqual(bought["positions"], {"000001": 100})
        self.assertEqual(len(bought["trades"]), 1)
        self.assertLess(bought["equity"], flat["equity"])
        plan["orders"] = [{"symbol": "000001", "shares": 100, "side": "sell"}]
        rejected = paper.settle(data, settlement(100000), rows, plan, days[1])
        self.assertEqual(rejected["trades"], [])
        self.assertEqual(rejected["cancelled"][0]["shares"], 100)
        self.assertTrue(rejected["cancelled"][0]["reason"])
        plan["created_at"] = days[1] + "T10:00:00+08:00"
        with self.assertRaisesRegex(ValueError, "before the session"):
            paper.settle(data, settlement(100000), rows, plan, days[1])

    def test_plan_uses_the_settled_account(self):
        self.record()
        with self.assertRaisesRegex(ValueError, "missing the account"):
            paper.accounts(self.root, ["2026-12-03"])
        paper.save_plan(self.root, {"as_of": "2026-12-02", "orders": []})
        self.record(last_at="2026-12-03", equity=points(("2026-12-03", 999000)))
        self.assertIsNone(paper.report(self.root)["plan"])
        with self.assertRaisesRegex(ValueError, "plan date"):
            paper.save_plan(self.root, {"as_of": "2026-12-02", "orders": []})

    def test_the_plan_is_reported_with_the_book(self):
        plan = {"as_of": "2026-12-02", "next_session": "2026-12-03",
                "orders": [{"symbol": "sh.600000", "side": "buy", "shares": 200}]}
        report = self.record(plan=plan)
        self.assertEqual(report["plan"]["orders"][0]["shares"], 200)
        reopened = paper.report(self.root)
        self.assertEqual(reopened["plan"]["next_session"], "2026-12-03")

    def test_live_open_executes_at_0930_marks_intraday_and_reconciles_at_close(self):
        from datetime import date, datetime
        from zoneinfo import ZoneInfo
        from tests.fee_fixture import settlement

        zone = ZoneInfo("Asia/Shanghai")
        plan = {
            "as_of": "2026-12-02",
            "next_session": "2026-12-03",
            "created_at": "2026-12-02T18:00:00+08:00",
            "orders": [
                {"symbol": "sh.600000", "side": "buy", "shares": 1000, "reason": "regime_h8"},
                {"symbol": "sz.000001", "side": "buy", "shares": 1000, "reason": "regime_h8"},
            ],
        }
        self.record(plan=plan)
        book_rules = settlement(1_000_000)
        quotes = {
            "sh.600000": {
                "code": "sh.600000", "name": "浦发银行", "open": 10.0, "previous_close": 9.9,
                "price": 10.5, "high": 10.6, "low": 9.95, "volume": 500_000, "amount": 5_100_000.0,
                "date": "2026-12-03", "time": "09:31:00", "data_at": "2026-12-03T09:31:00+08:00",
            },
            "sz.000001": {
                "code": "sz.000001", "name": "平安银行", "open": 0.0, "previous_close": 12.0,
                "price": 12.0, "high": 0.0, "low": 0.0, "volume": 0, "amount": 0.0,
                "date": "2026-12-03", "time": "09:31:00", "data_at": "2026-12-03T09:31:00+08:00",
            },
        }
        kwargs = dict(
            rules=book_rules.trade_rules, limits=book_rules.limits,
            liquidity_as_of=date(2026, 12, 2),
            amount20={"sh.600000": 100_000_000.0, "sz.000001": 100_000_000.0},
            volume20={"sh.600000": 10_000_000.0, "sz.000001": 10_000_000.0},
            quotes=quotes,
        )
        # Refuses before 09:30 open.
        with self.assertRaisesRegex(ValueError, "has not opened"):
            paper.execute_open_quotes(self.root, now=datetime(2026, 12, 3, 9, 24, tzinfo=zone), **kwargs)

        # Executes immediately at 09:31 using live opening quote (no EOD download needed).
        summary = paper.execute_open_quotes(self.root, now=datetime(2026, 12, 3, 9, 31, tzinfo=zone), **kwargs)
        self.assertIsNone(summary["plan"])
        session = summary["session"]
        self.assertEqual(session["at"], "2026-12-03")
        self.assertEqual(session["positions"], {"sh.600000": 1000})
        self.assertEqual(len(session["trades"]), 1)
        self.assertEqual(session["cancelled"][0]["symbol"], "sz.000001")
        self.assertEqual(session["cancelled"][0]["reason"], "suspended_or_zero_volume")

        # Live intraday MTM reflects price rising to 10.50 without mutating rows.
        live = paper.mark_live(summary, quotes, now=datetime(2026, 12, 3, 10, 15, tzinfo=zone))
        self.assertEqual(live["phase"], "trading")
        mark = live["marks"]["sh.600000"]
        self.assertEqual(mark["price"], 10.5)
        self.assertAlmostEqual(mark["cost"], 10.0, delta=0.05)
        self.assertAlmostEqual(mark["pnl"], live["change"], places=2)
        self.assertGreater(live["change"], 400.0)
        self.assertEqual(len(paper.report(self.root)["rows"]), 1)

        # EOD reconciliation appends close row and clears intraday session.
        paper.append_close(
            self.root,
            {"at": "2026-12-03", "cash": session["cash"], "equity": live["equity"],
             "positions": session["positions"], "trades": session["trades"]},
            plan,
        )
        closed = paper.report(self.root)
        self.assertIsNone(closed["session"])
        self.assertEqual([r["at"] for r in closed["rows"]], ["2026-12-02", "2026-12-03"])

    def test_is_st_name_recognizes_a_share_risk_warning_and_delisting_tags(self):
        for tag in ("*ST尼雅", "ST惠程", "*ST 帅电", "S*ST前锋", "SST万鸿", "PT水仙", "退市商城", "海润退"):
            self.assertTrue(paper.is_st_name(tag), tag)
        for normal in ("浦发银行", "华泰股份", "中国石油", "", None):
            self.assertFalse(paper.is_st_name(normal), repr(normal))

    def test_execute_open_quotes_st_gate_is_opt_in_and_never_blocks_sells(self):
        from datetime import date, datetime
        from zoneinfo import ZoneInfo
        from tests.fee_fixture import settlement

        zone = ZoneInfo("Asia/Shanghai")
        # Default exclude_st=False keeps frozen strategies faithful to their backtest.
        plan_buy = {
            "as_of": "2026-12-02", "next_session": "2026-12-03",
            "created_at": "2026-12-02T18:00:00+08:00",
            "orders": [
                {"symbol": "sh.600084", "side": "buy", "shares": 1000, "reason": "test"},
                {"symbol": "sh.600000", "side": "buy", "shares": 1000, "reason": "test"},
            ],
        }
        self.record(plan=plan_buy)
        book_rules = settlement(1_000_000)
        quotes = {
            "sh.600084": {
                "code": "sh.600084", "name": "*ST尼雅", "open": 3.5, "previous_close": 3.5,
                "price": 3.55, "high": 3.6, "low": 3.45, "volume": 500_000, "amount": 1_750_000.0,
                "date": "2026-12-03", "time": "09:31:00", "data_at": "2026-12-03T09:31:00+08:00",
            },
            "sh.600000": {
                "code": "sh.600000", "name": "浦发银行", "open": 10.0, "previous_close": 10.0,
                "price": 10.1, "high": 10.2, "low": 9.9, "volume": 500_000, "amount": 5_000_000.0,
                "date": "2026-12-03", "time": "09:31:00", "data_at": "2026-12-03T09:31:00+08:00",
            },
        }
        common = dict(
            rules=book_rules.trade_rules, limits=book_rules.limits,
            liquidity_as_of=date(2026, 12, 2),
            amount20={"sh.600084": 50_000_000.0, "sh.600000": 100_000_000.0},
            volume20={"sh.600084": 10_000_000.0, "sh.600000": 10_000_000.0},
            quotes=quotes, now=datetime(2026, 12, 3, 9, 31, tzinfo=zone),
        )
        # Opt-in exclude_st=True blocks ST buy, fills normal buy.
        summary = paper.execute_open_quotes(self.root, exclude_st=True, **common)
        self.assertEqual(summary["session"]["positions"], {"sh.600000": 1000})
        self.assertEqual(summary["session"]["cancelled"], [{
            "symbol": "sh.600084", "side": "buy", "shares": 1000, "reason": "st_risk_warning",
        }])

        # Even with exclude_st=True, selling an already-held ST position must execute.
        with TemporaryDirectory() as tmp2:
            root2 = Path(tmp2)
            paper.record(
                root2, config="a.json", strategy="s", start="2026-12-02", run_id="r1",
                last_at="2026-12-02", final_equity=1_000_000.0, initial_cash=1_000_000.0,
                equity=points(("2026-12-02", 1_000_000.0)),
                trades=[{"trade_date": "2026-12-02", "symbol": "sh.600084", "side": "buy",
                         "shares": 1000, "price": 3.5, "gross_amount": 3500.0}],
                plan={
                    "as_of": "2026-12-02", "next_session": "2026-12-03",
                    "created_at": "2026-12-02T18:00:00+08:00",
                    "orders": [{"symbol": "sh.600084", "side": "sell", "shares": 1000, "reason": "exit"}],
                },
            )
            sold = paper.execute_open_quotes(root2, exclude_st=True, **common)
            self.assertEqual(sold["session"]["positions"], {})
            self.assertEqual(len(sold["session"]["trades"]), 1)
            self.assertEqual(sold["session"]["trades"][0]["side"], "sell")
            self.assertEqual(sold["session"]["cancelled"], [])

    def test_market_excludes_st_reads_market_filters_not_strategy_params(self):
        from backend import _market_excludes_st

        # Strategy params must never couple to framework execution gates.
        self.assertFalse(_market_excludes_st({"params": {"exclude_st": 1}, "market": {"scope": "CN_A_SH_SZ"}}))
        self.assertFalse(_market_excludes_st({"market": {"scope": "CN_A_SH_SZ"}}))
        # Market contract filters are the single source of truth across backtest & paper.
        self.assertTrue(_market_excludes_st({
            "market": {"scope": "CN_A_SH_SZ", "filters": [{"field": "isST", "op": "eq", "value": 0}]},
        }))
        self.assertTrue(_market_excludes_st({
            "market": {"scope": "CN_A_SH_SZ", "filters": [{"field": "isST", "op": "ne", "value": 1}]},
        }))
        self.assertTrue(_market_excludes_st({
            "market": {"scope": "CN_A_SH_SZ", "filters": [{"field": "isST", "op": "lt", "value": 1}]},
        }))
        self.assertFalse(_market_excludes_st({
            "market": {"scope": "CN_A_SH_SZ", "filters": [{"field": "isST", "op": "eq", "value": 1}]},
        }))


if __name__ == "__main__":
    unittest.main()
