"""Tests for point-in-time BaoStock index constituent collection and SCD Type 2 diffs."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from collect.methods import BaostockIndexMembers, DEFAULT_METHODS, IndexMembersImport, Methods
import io
import json
from market import DataBus
from plugins.data import Adapter
from protocol import DataQuery, Dataset, HistoryDay, MarketFrame, TableDef
from storage import DataStore


class _FakeResponse:
    def __init__(self, fields, rows, error_code="0", error_msg=""):
        self.fields = list(fields)
        self._rows = list(rows)
        self._idx = -1
        self.error_code = error_code
        self.error_msg = error_msg

    def next(self):
        self._idx += 1
        return self._idx < len(self._rows)

    def get_row_data(self):
        return self._rows[self._idx]


class BaostockIndexMembersTests(unittest.TestCase):
    def test_registered_in_default_methods(self):
        self.assertIs(DEFAULT_METHODS["baostock_index_members"], BaostockIndexMembers)

    def test_sample_dates_aligns_weekly_mondays_and_keeps_bounds(self):
        # 2024-01-03 is Wednesday, next Mondays are 01-08, 01-15, end is 2024-01-17 (Wed)
        dates = BaostockIndexMembers.sample_dates(date(2024, 1, 3), date(2024, 1, 17))
        self.assertEqual(dates, [date(2024, 1, 3), date(2024, 1, 8), date(2024, 1, 15), date(2024, 1, 17)])

    def test_transitions_emit_compact_scd2_diffs_and_honor_prior(self):
        snaps = [
            (date(2024, 1, 1), {"sh.600000": "浦发银行", "sh.600036": "招商银行"}),
            # Same set next week -> zero redundant rows emitted!
            (date(2024, 1, 8), {"sh.600000": "浦发银行", "sh.600036": "招商银行"}),
            # Rebalance: drop 600000, add 600519
            (date(2024, 1, 15), {"sh.600036": "招商银行", "sh.600519": "贵州茅台"}),
        ]
        rows = BaostockIndexMembers.transitions("hs300", snaps)
        self.assertEqual(len(rows), 4)
        self.assertEqual(
            [(r["code"], r["effective"], r["included"]) for r in rows],
            [
                ("sh.600000", "2024-01-01", True),
                ("sh.600036", "2024-01-01", True),
                ("sh.600519", "2024-01-15", True),
                ("sh.600000", "2024-01-15", False),
            ],
        )
        # Incremental diff using prior active set emits exact addition + removal.
        inc = BaostockIndexMembers.transitions(
            "hs300",
            [(date(2024, 1, 22), {"sh.600519": "贵州茅台", "sz.000001": "平安银行"})],
            prior={"sh.600036": "招商银行", "sh.600519": "贵州茅台"},
        )
        self.assertEqual(
            [(r["code"], r["included"]) for r in inc],
            [("sz.000001", True), ("sh.600036", False)],
        )

    def test_collect_publish_and_end_to_end_adapter_pit_filtering(self):
        fields = ["updateDate", "code", "code_name"]
        by_date = {
            "2024-01-01": [["2024-01-01", "sh.600000", "浦发银行"], ["2024-01-01", "sh.600036", "招商银行"]],
            "2024-01-08": [["2024-01-08", "sh.600036", "招商银行"], ["2024-01-08", "sh.600519", "贵州茅台"]],
        }
        fake_bs = SimpleNamespace(
            login=lambda: SimpleNamespace(error_code="0", error_msg=""),
            logout=lambda: SimpleNamespace(error_code="0", error_msg=""),
            query_hs300_stocks=lambda date="": _FakeResponse(fields, by_date.get(date, [])),
        )
        with TemporaryDirectory() as tmp:
            data = DataBus(DataStore(Path(tmp)))
            self.addCleanup(data.close)
            source = {
                "id": "cn_index_members",
                "storage_id": "cn_index_members",
                "method": "baostock_index_members",
                "data_type": "index_members",
                "params": {"key_fields": ["index_id", "code", "effective", "known"]},
            }
            handler = BaostockIndexMembers({"params": {"interval": 0.001}})
            with patch.dict("sys.modules", {"baostock": fake_bs}):
                packet = handler.collect({"indices": ["hs300"], "dates": ["2024-01-01", "2024-01-08"]})
            published = Methods(data).publish(source, packet)
            self.assertEqual(published["records"], 4)
            self.assertEqual(published["failures"], [])

            # Wire market registry and verify Adapter.candidates + Adapter.market honor PIT rebalance.
            data.define(TableDef("bars", {"code": "VARCHAR"}, ("code",)))
            data.save_manifest("cn_a", {
                "schema": 3,
                "scope": {"universe": "CN_A", "symbols": ["sh.600000", "sh.600036", "sh.600519"]},
                "fields": {}, "calendar": "calendar:cn_a",
                "inputs": {"bars": "lake:bars", "calendar": "calendar:cn_a"},
            })
            data.update_registry(lambda reg: {
                **reg,
                "markets": [{
                    "scope": "CN_A_SH_SZ", "dataset_id": "cn_a", "calendar": "calendar:cn_a",
                    "currency": "CNY", "execution": "cn_a_share", "timezone": "Asia/Shanghai",
                    "session_open": "09:30", "session_close": "15:00",
                    "code_normalizer": "normalize_security_id",
                    "code_pattern": r"(?:sh\.(?:60|68)\d{4}|sz\.(?:00|30)\d{4})",
                    "members": {
                        "source": "cn_index_members", "code": "code", "index": "index_id",
                        "effective": "effective", "known": "known", "included": "included",
                    },
                    "fields": {},
                }],
            })
            cands = Adapter.candidates(
                data, {"scope": "CN_A_SH_SZ", "index": "hs300"}, "cn_a",
                date(2024, 1, 2), date(2024, 1, 9),
            )
            self.assertEqual(set(cands), {"sh.600000", "sh.600036", "sh.600519"})

            syms = ("sh.600000", "sh.600036", "sh.600519")
            days = (date(2024, 1, 2), date(2024, 1, 8))
            recs = [
                HistoryDay(
                    d,
                    MarketFrame(datetime.fromisoformat(f"{d}T15:00:00+08:00"), "CN",
                                {s: {"close": 10.0} for s in syms}, history={s: () for s in syms}),
                    {}, {}, {}, {}, {}, {}, date(2024, 1, 1), (),
                )
                for d in days
            ]
            ds = Dataset("cn_a", tuple(recs), {}, {}, {"universe": "CN_A", "symbols": syms},
                         (*days, date(2024, 1, 9)), ("close",), 1)
            q = DataQuery("cn_a", days[0], days[-1], ("close",), 1, "raw",
                          market={"scope": "CN_A_SH_SZ", "index": "hs300"})
            filtered = Adapter.market(data, q, ds)
            self.assertEqual(tuple(filtered.records[0].frame.fields), ("sh.600000", "sh.600036"))
            self.assertEqual(tuple(filtered.records[1].frame.fields), ("sh.600036", "sh.600519"))


class IndexMembersImportTests(unittest.TestCase):
    def test_registered_in_default_methods(self):
        self.assertIs(DEFAULT_METHODS["index_members_import"], IndexMembersImport)

    def test_tushare_snapshot_csv_filters_index_normalizes_codes_and_publishes_pit_csi1000(self):
        with TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "tushare_index_weight.csv"
            csv_path.write_text(
                "\n".join([
                    "index_code,con_code,trade_date,weight",
                    # Unrelated index row must be filtered out when index_id='csi1000'
                    "000300.SH,600519.SH,20240614,5.0",
                    # Snapshot 1 (pre-rebalance): 000001.SZ + 600000.SH
                    "000852.SH,000001.SZ,20240614,0.12",
                    "000852.SH,600000.SH,20240614,0.10",
                    # Snapshot 2 (June semi-annual rebalance): drop 600000.SH, add 300001.SZ
                    "000852.SH,000001.SZ,20240617,0.12",
                    "000852.SH,300001.SZ,20240617,0.11",
                ]),
                encoding="utf-8",
            )
            packet = IndexMembersImport().collect({"path": str(csv_path), "index_id": "csi1000"})
            self.assertEqual(packet["scope"]["format"], "snapshots")
            self.assertEqual(packet["scope"]["indices"], ["csi1000"])
            self.assertEqual(packet["scope"]["snapshots"], 2)
            self.assertEqual(packet["scope"]["min_members"], 2)
            self.assertEqual(packet["scope"]["max_members"], 2)
            self.assertEqual(
                [(r["index_id"], r["code"], r["effective"], r["included"]) for r in packet["records"]],
                [
                    ("csi1000", "sh.600000", "2024-06-14", True),
                    ("csi1000", "sz.000001", "2024-06-14", True),
                    ("csi1000", "sz.300001", "2024-06-17", True),
                    ("csi1000", "sh.600000", "2024-06-17", False),
                ],
            )

            data = DataBus(DataStore(Path(tmp) / "store"))
            self.addCleanup(data.close)
            source = {
                "id": "cn_index_members_import",
                "storage_id": "cn_index_members",
                "method": "index_members_import",
                "data_type": "index_members",
                "params": {"key_fields": ["index_id", "code", "effective", "known"]},
            }
            published = Methods(data).publish(source, packet)
            self.assertEqual(published["records"], 4)
            self.assertEqual(published["failures"], [])

            data.define(TableDef("bars", {"code": "VARCHAR"}, ("code",)))
            syms = ("sh.600000", "sz.000001", "sz.300001")
            data.save_manifest("cn_a", {
                "schema": 3,
                "scope": {"universe": "CN_A", "symbols": list(syms)},
                "fields": {}, "calendar": "calendar:cn_a",
                "inputs": {"bars": "lake:bars", "calendar": "calendar:cn_a"},
            })
            data.update_registry(lambda reg: {
                **reg,
                "markets": [{
                    "scope": "CN_A_SH_SZ", "dataset_id": "cn_a", "calendar": "calendar:cn_a",
                    "currency": "CNY", "execution": "cn_a_share", "timezone": "Asia/Shanghai",
                    "session_open": "09:30", "session_close": "15:00",
                    "code_normalizer": "normalize_security_id",
                    "code_pattern": r"(?:sh\.(?:60|68)\d{4}|sz\.(?:00|30)\d{4})",
                    "members": {
                        "source": "cn_index_members", "code": "code", "index": "index_id",
                        "effective": "effective", "known": "known", "included": "included",
                    },
                    "fields": {},
                }],
            })
            days = (date(2024, 6, 14), date(2024, 6, 17))
            recs = [
                HistoryDay(
                    d,
                    MarketFrame(datetime.fromisoformat(f"{d}T15:00:00+08:00"), "CN",
                                {s: {"close": 10.0} for s in syms}, history={s: () for s in syms}),
                    {}, {}, {}, {}, {}, {}, date(2024, 6, 14), (),
                )
                for d in days
            ]
            ds = Dataset("cn_a", tuple(recs), {}, {}, {"universe": "CN_A", "symbols": syms},
                         (*days, date(2024, 6, 18)), ("close",), 1)
            q = DataQuery("cn_a", days[0], days[-1], ("close",), 1, "raw",
                          market={"scope": "CN_A_SH_SZ", "index": "csi1000"})
            filtered = Adapter.market(data, q, ds)
            self.assertEqual(tuple(filtered.records[0].frame.fields), ("sh.600000", "sz.000001"))
            self.assertEqual(tuple(filtered.records[1].frame.fields), ("sz.000001", "sz.300001"))

    def test_interval_csv_supports_joinquant_codes_sentinels_and_reentry(self):
        with TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "jq_csi1000_intervals.csv"
            csv_path.write_text(
                "\n".join([
                    "code,in_date,out_date,name",
                    "000001.XSHE,2023-06-12,2023-12-11,平安银行",
                    "000001.XSHE,2024-06-17,9999-12-31,平安银行",
                    "600000.XSHG,2023-06-12,,浦发银行",
                    "1,2024-06-17,2024-12-16,零填充测试",
                ]),
                encoding="utf-8",
            )
            packet = IndexMembersImport().collect({"path": str(csv_path), "index_id": "000852"})
            self.assertEqual(packet["scope"]["format"], "intervals")
            self.assertEqual(packet["scope"]["indices"], ["csi1000"])
            events = [(r["code"], r["effective"], r["included"]) for r in packet["records"]]
            self.assertIn(("sz.000001", "2023-06-12", True), events)
            self.assertIn(("sz.000001", "2023-12-11", False), events)
            self.assertIn(("sz.000001", "2024-06-17", True), events)
            self.assertIn(("sh.600000", "2023-06-12", True), events)
            # 9999-12-31 sentinel must NOT emit a fake removal event.
            self.assertFalse(any(eff.startswith("9999") for _, eff, _ in events))

    def test_tushare_http_pull_chunks_windows_and_builds_scd2_diffs(self):
        calls = []

        class _Resp(io.BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *args):
                self.close()

        def _fake_urlopen(req, timeout=30):
            body = json.loads(req.data.decode("utf-8"))
            calls.append(body["params"])
            start = body["params"]["start_date"]
            if start == "20240101":
                items = [
                    ["000852.SH", "000001.SZ", "20240131", 0.1],
                    ["000852.SH", "600000.SH", "20240131", 0.1],
                ]
            else:
                items = [
                    ["000852.SH", "000001.SZ", "20240617", 0.1],
                    ["000852.SH", "300001.SZ", "20240617", 0.1],
                ]
            payload = {
                "code": 0,
                "msg": "",
                "data": {"fields": ["index_code", "con_code", "trade_date", "weight"], "items": items},
            }
            return _Resp(json.dumps(payload).encode("utf-8"))

        with patch("collect.methods.urlopen", side_effect=_fake_urlopen):
            packet = IndexMembersImport().collect({
                "provider": "tushare",
                "token": "demo-token",
                "index_id": "csi1000",
                "start": "2024-01-01",
                "end": "2024-06-30",
                "chunk_days": 100,
            })
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0]["index_code"], "000852.SH")
        self.assertEqual(
            [(r["code"], r["effective"], r["included"]) for r in packet["records"]],
            [
                ("sh.600000", "2024-01-31", True),
                ("sz.000001", "2024-01-31", True),
                ("sz.300001", "2024-06-17", True),
                ("sh.600000", "2024-06-17", False),
            ],
        )


if __name__ == "__main__":
    unittest.main()
