"""Step 2 离线只读测试：不连接现场 EPICS，不写业务数据库。

运行：/data/dev_anis/venv_anis/bin/python -m unittest -v test_step2_offline
"""

from __future__ import annotations

import ast
import glob
import os
import sqlite3
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone

from db import (
    BEIJING_TZ,
    STATUS_BEAM_ON,
    STATUS_FORMAL,
    STATUS_RUN_END,
    STATUS_SWAPPING,
    STATUS_WAITING,
    AnisDB,
    beijing_now_text,
    increment_sample_no,
)
from epics_env import ReadOnlyPVClient, load_env_file
from parser import parse_gongkuang
from recorder import (
    PV_BEAMSIZE,
    PV_BEAMTIME,
    PV_CTRL_STAT,
    PV_DOOR,
    PV_EXP_DESC,
    PV_FLUX_A,
    PV_GONGKUANG,
    PV_MAGNET,
    PV_POWER,
    PV_PROPOSAL,
    PV_RUN_END,
    PV_RUN_NO,
    PV_RUN_START,
    PV_RUNTIME,
    PV_SHUTTER_OFF,
    PV_SHUTTER_ON,
    PV_TOTAL_A,
    PV_TOTAL_B,
    PV_TOTAL_C,
    PV_USER_ID,
    AnisRecorder,
)
from server import (
    export_filename_suffix,
    format_audit_log_line,
    format_audit_note_line,
    format_range_label,
    normalize_audit_message,
    parse_beijing_time_ms,
)

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
GONGKUANG = "I4II1,-0.11KW,FC:0cm,0W;TF:0cm;M:On"


class FakeClock:
    def __init__(self, start_ms: int = 1_700_000_000_000):
        self.now_ms = int(start_ms)

    def __call__(self) -> int:
        return self.now_ms

    def advance(self, delta_ms: int) -> int:
        self.now_ms += int(delta_ms)
        return self.now_ms


class FakePV:
    def __init__(self, name: str, values: dict):
        self.pvname = name
        self.connected = True
        self.timestamp = 0.0
        self._values = values
        self.callbacks = []

    def get(self, *args, **kwargs):
        value = self._values[self.pvname]
        if kwargs.get("as_string"):
            return str(value)
        return value

    def add_callback(self, callback):
        self.callbacks.append(callback)
        return 1

    def _detach_callbacks(self):
        self.callbacks.clear()


class FakePVFactory:
    def __init__(self, values: dict):
        self.values = dict(values)
        self.pvs: dict[str, FakePV] = {}

    def __call__(self, name: str) -> FakePV:
        if name not in self.pvs:
            self.pvs[name] = FakePV(name, self.values)
        return self.pvs[name]

    def fire(self, name: str, value, timestamp: float | None = None) -> None:
        self.values[name] = value
        for callback in list(self.pvs[name].callbacks):
            callback(pvname=name, value=value, timestamp=timestamp or time.time())

    def fire_conn(self, connected: bool) -> None:
        """模拟 pyepics 的断线/重连回调（kwargs 中只带 conn）。"""
        for pv in self.pvs.values():
            pv.connected = connected
        for pv in self.pvs.values():
            for callback in list(pv.callbacks):
                callback(pvname=pv.pvname, conn=connected)


class ParserTest(unittest.TestCase):
    def test_sample_string(self):
        parsed = parse_gongkuang(GONGKUANG)
        self.assertTrue(parsed.ok)
        self.assertEqual(parsed.code, "I4II1")
        self.assertEqual(parsed.channels, (4, 1))
        self.assertEqual(parsed.channel_combo, "4, 1")
        self.assertAlmostEqual(parsed.power_kw, -0.11)
        self.assertEqual(parsed.fc, "0cm,0W")
        self.assertEqual(parsed.tf, "0cm")
        self.assertEqual(parsed.magnet, "On")
        self.assertEqual(parsed.raw, GONGKUANG)

    def test_bad_formats_degrade_without_raising(self):
        for raw in ("", None, "garbage", ",,,", "I4II1,oops"):
            parsed = parse_gongkuang(raw)
            self.assertIsNotNone(parsed)
            self.assertIsInstance(parsed.as_dict(), dict)
        self.assertFalse(parse_gongkuang("").ok)
        self.assertFalse(parse_gongkuang("garbage").ok)
        self.assertIsNone(parse_gongkuang("garbage").code)


class AuditMessageNormalizationTest(unittest.TestCase):
    def test_legacy_messages_are_normalized(self):
        cases = {
            "屏蔽门开启：散射室进入换样状态，实验描述 1211":
                "屏蔽门开启：散射室进入换样状态",
            "屏蔽门关闭：闭锁复位，进入待出束状态，实验描述 1211":
                "屏蔽门关闭：闭锁复位，进入待出束状态",
            "Run #2274 已归档：时长 153569.3 s，A/B/C 冻结注量 7327.39 / 4164.2 / 2642.665，判定为「调试/未启流控」":
                "Run #2274 已归档：束流时长 153569.3 s，注量(Total / ≥1MeV / ≥10MeV)：7327.39 / 4164.2 / 2642.665 (10^9 n/cm²)，Run结束",
            "中子开关开启（t0）：建立 Run 记录，450 ms 后锁定样品与工况快照":
                "中子开关开启（t0）：建立 Run 开始记录，锁定样品与工况快照",
            "Run #2278 已归档：束流时长 3006.0 s，注量(Total / ≥1MeV / ≥10MeV)：4.749 / 3.401 / 2.532 (10^9 n/cm²)，判定为「Run结束」":
                "Run #2278 已归档：束流时长 3006.0 s，注量(Total / ≥1MeV / ≥10MeV)：4.749 / 3.401 / 2.532 (10^9 n/cm²)，Run结束",
            "Run #2275 快照锁定：样品 1211，课题 P112026101200001，孔道 4, 1，束斑 6X10，A/B/C 注量待 t1 冻结":
                "Run #2275 快照锁定：样品 1211，课题 P112026101200001，孔道 4, 1，束斑 6X10",
            "Run #2275 快照锁定：样品 1211，课题 P112026101200001，孔道 4, 1，束斑 6X10，Total / ≥1MeV / ≥10MeV 注量待 t1 冻结":
                "Run #2275 快照锁定：样品 1211，课题 P112026101200001，孔道 4, 1，束斑 6X10",
        }
        for raw, expected in cases.items():
            with self.subTest(raw=raw):
                self.assertEqual(normalize_audit_message(raw), expected)


class DatabaseTest(unittest.TestCase):
    def test_sample_number_and_run_lifecycle(self):
        self.assertEqual(increment_sample_no("B04"), "B05")
        self.assertEqual(increment_sample_no("B099"), "B100")

        db = AnisDB(":memory:")
        # 样品号只读：开门/关门只记录 PV 值，绝不递增
        run_id = db.mark_door_open(3000, "B04")
        run = db.get_run(run_id)
        self.assertEqual(run["status"], STATUS_SWAPPING)
        self.assertEqual(run["door_open_ms"], 3000)
        self.assertEqual(run["sample_no"], "B04")

        db.mark_door_closed(4000, "B04")
        run = db.get_run(run_id)
        self.assertEqual(run["status"], STATUS_WAITING)
        self.assertEqual(run["sample_no"], "B04")
        self.assertEqual(run["door_close_ms"], 4000)
        self.assertFalse(hasattr(db, "bump_sample_no"))
        self.assertFalse(hasattr(db, "bump_pending_sample"))

        db.log_event("测试事件", ts_ms=4001, detail="ok", run_id=run_id)
        logs = db.list_audit_logs(limit=5)
        self.assertEqual(logs[0]["event"], "测试事件")
        self.assertEqual(logs[0]["ts_ms"], 4001)

    def test_run_status_only_beam_on_and_run_end(self):
        db = AnisDB(":memory:")
        run_id = db.mark_door_open(3000, "B04")
        db.mark_door_closed(4000, "B04")
        db.lock_run_snapshot(4500, {"run_no": 2275, "gongkuang_raw": GONGKUANG})
        beam_on = db.list_runs(limit=10)[0]
        self.assertEqual(beam_on["status"], STATUS_BEAM_ON)
        self.assertEqual(beam_on["classification"], STATUS_BEAM_ON)

        db.finalize_run(run_id, 5000, 10.0, "调试/未启流控")
        archived = db.list_runs(limit=10)[0]
        self.assertEqual(archived["status"], STATUS_RUN_END)
        self.assertEqual(archived["classification"], STATUS_RUN_END)
        self.assertTrue(archived["is_debug"])
        self.assertFalse(archived["is_formal"])

        conn = db._connect()
        try:
            conn.execute(
                "UPDATE runs SET status='实验结束', classification='实验结束' WHERE id=?",
                (run_id,),
            )
            conn.commit()
        finally:
            conn.close()
        legacy = db.list_runs(limit=10)[0]
        self.assertEqual(legacy["status"], STATUS_RUN_END)
        self.assertEqual(legacy["classification"], STATUS_RUN_END)
        self.assertTrue(legacy["is_debug"])

    def test_time_range_filters_for_runs_and_logs(self):
        db = AnisDB(":memory:")
        start_ms = parse_beijing_time_ms("2026-12-14 08:00:00")
        end_ms = parse_beijing_time_ms("2026-12-14 20:00:00", end_of_day=True)
        self.assertIsNotNone(start_ms)
        self.assertIsNotNone(end_ms)

        assert start_ms is not None and end_ms is not None
        db.mark_door_open(start_ms - 1000, "B04")
        db.mark_door_closed(start_ms - 500, "B04")
        db.lock_run_snapshot(start_ms, {"run_no": 2280, "gongkuang_raw": GONGKUANG})
        db.finalize_run(1, start_ms + 1000, 12.0, "正式实验")

        db.mark_door_open(end_ms + 1000, "B04")
        db.mark_door_closed(end_ms + 1500, "B04")
        db.lock_run_snapshot(end_ms + 2000, {"run_no": 2281, "gongkuang_raw": GONGKUANG})

        db.log_event("区间内事件", ts_ms=start_ms)
        db.log_event("区间外事件", ts_ms=start_ms - 1)
        db.log_event("闭区间终点事件", ts_ms=end_ms)
        db.log_event("结束时间之后事件", ts_ms=end_ms + 1)

        runs = db.list_runs(limit=100, start_ms=start_ms, end_ms=end_ms)
        self.assertEqual([r["run_no"] for r in runs], [2280.0])

        only_start = db.list_runs(limit=100, start_ms=end_ms + 2000)
        self.assertEqual([r["run_no"] for r in only_start], [2281.0])

        only_end = db.list_runs(limit=100, end_ms=start_ms - 1500)
        self.assertEqual(only_end, [])

        logs = db.list_logs(limit=100, start_ms=start_ms, end_ms=end_ms)
        self.assertEqual(
            [row["event"] for row in logs],
            ["闭区间终点事件", "区间内事件"],
        )
        self.assertEqual(
            [row["event"] for row in db.list_logs(limit=100, start_ms=end_ms + 1)],
            ["结束时间之后事件"],
        )
        self.assertEqual(
            [row["event"] for row in db.list_logs(limit=100, end_ms=start_ms - 1)],
            ["区间外事件"],
        )

    def test_beijing_time_parsing_and_export_helpers(self):
        start_ms = parse_beijing_time_ms("2026-12-14T08:10:18")
        end_ms = parse_beijing_time_ms("2026-12-14", end_of_day=True)
        assert start_ms is not None and end_ms is not None
        self.assertEqual(start_ms, 1797207018000)
        self.assertEqual(end_ms - start_ms, 15 * 3600 * 1000 + 49 * 60 * 1000 + 41 * 1000)
        self.assertEqual(parse_beijing_time_ms(""), None)
        self.assertEqual(parse_beijing_time_ms("--"), None)
        self.assertEqual(format_range_label(None, None), "全部时间")
        self.assertEqual(format_range_label(start_ms, end_ms), "2026-12-14 08:10:18 ~ 2026-12-14 23:59:59")
        self.assertEqual(export_filename_suffix(None, None), "")
        self.assertEqual(
            export_filename_suffix(start_ms, None),
            "_20261214081018-any",
        )

    def test_user_and_beam_history_times_use_beijing_timezone(self):
        expected = beijing_now_text()
        self.assertRegex(expected, r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")
        utc_now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        bj_now = datetime.now(BEIJING_TZ).strftime("%Y-%m-%d %H:%M:%S")
        self.assertEqual(expected, bj_now)

        db = AnisDB(":memory:")
        user = db.create_user("tzcheck", "时区检查", "hash-not-used", role="viewer")
        self.assertEqual(user["created_at"], expected)
        db.mark_user_login(int(user["id"]))
        stored = db.get_public_user(int(user["id"]))
        self.assertIsNotNone(stored)
        self.assertRegex(stored["last_login_at"], r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")
        self.assertLessEqual(abs(
            (datetime.strptime(stored["last_login_at"], "%Y-%m-%d %H:%M:%S")
             - datetime.now(BEIJING_TZ).replace(tzinfo=None)).total_seconds()
        ), 5)

        db.add_beam_time_history("单段查询", "--", bj_now, bj_now, 3600, 1.0)
        history = db.list_beam_time_history(limit=5)[0]
        self.assertEqual(history["created_at"], expected)
        self.assertNotEqual(expected, utc_now)

    def test_legacy_utc_timestamps_migrate_once_without_touching_utc_range(self):
        with tempfile.TemporaryDirectory(dir=PROJECT_DIR) as tmpdir:
            path = os.path.join(tmpdir, "tz.db")
            conn = sqlite3.connect(path)
            try:
                conn.executescript(
                    """
                    CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_ms INTEGER NOT NULL);
                    CREATE TABLE users (
                        id INTEGER PRIMARY KEY AUTOINCREMENT, username TEXT, real_name TEXT,
                        dept TEXT, password_hash TEXT, role TEXT, status TEXT,
                        upgrade_requested INTEGER, created_at TEXT, last_login_at TEXT
                    );
                    CREATE TABLE beam_time_history (
                        id INTEGER PRIMARY KEY AUTOINCREMENT, created_at TEXT, mode TEXT,
                        label TEXT, start_utc TEXT, end_utc TEXT,
                        beam_seconds INTEGER, beam_hours REAL
                    );
                    INSERT INTO users(username, real_name, dept, password_hash, role, status,
                        upgrade_requested, created_at, last_login_at)
                    VALUES ('legacy', '历史用户', '', 'hash', 'viewer', 'active', 0,
                        '2026-12-13 01:56:20', '2026-12-26 00:22:40');
                    INSERT INTO beam_time_history(created_at, mode, label, start_utc, end_utc,
                        beam_seconds, beam_hours)
                    VALUES ('2026-12-26 02:43:12', '单段查询', '--',
                        '2026-12-26 01:15:27', '2026-12-26 02:15:27', 3600, 1.0);
                    INSERT INTO settings(key, value, updated_ms)
                    VALUES ('beam_time_history_schema_version', '2', 1);
                    """
                )
                conn.commit()
            finally:
                conn.close()

            db = AnisDB(path)
            user = db.get_user_by_username("legacy")
            self.assertEqual(user["created_at"], "2026-12-13 09:56:20")
            self.assertEqual(user["last_login_at"], "2026-12-26 08:22:40")
            history = db.list_beam_time_history(limit=5)[0]
            self.assertEqual(history["created_at"], "2026-12-26 10:43:12")
            self.assertEqual(history["start_utc"], "2026-12-26 01:15:27")
            self.assertEqual(history["end_utc"], "2026-12-26 02:15:27")

            # 再次初始化不得重复 +8 小时
            db2 = AnisDB(path)
            user2 = db2.get_user_by_username("legacy")
            self.assertEqual(user2["last_login_at"], "2026-12-26 08:22:40")
            history2 = db2.list_beam_time_history(limit=5)[0]
            self.assertEqual(history2["created_at"], "2026-12-26 10:43:12")

    def test_audit_log_note_roundtrip_keeps_original_content(self):
        db = AnisDB(":memory:")
        log_id = db.log_event(
            "屏蔽门开启",
            ts_ms=1798253493000,
            category="DOOR",
            message="屏蔽门开启：散射室进入换样状态",
        )
        before = db.list_logs(limit=5)[0]
        self.assertIsNone(before.get("note"))
        self.assertIsNone(before.get("note_by"))
        self.assertIsNone(before.get("note_at"))

        updated = db.update_audit_log_note(
            log_id,
            "  换样人员已确认  ",
            note_by="operator1",
            note_at="2026-12-26 11:00:00",
        )
        self.assertIsNotNone(updated)
        self.assertEqual(updated["note"], "换样人员已确认")
        self.assertEqual(updated["note_by"], "operator1")
        self.assertEqual(updated["note_at"], "2026-12-26 11:00:00")
        self.assertEqual(updated["ts_ms"], before["ts_ms"])
        self.assertEqual(updated["category"], before["category"])
        self.assertEqual(updated["message"], before["message"])

        line = format_audit_log_line(updated)
        note_line = format_audit_note_line(updated)
        self.assertEqual(line, "[2026-12-26 10:51:33] [DOOR] 屏蔽门开启：散射室进入换样状态")
        self.assertEqual(note_line, "    ↳ [批注 | operator1 | 2026-12-26 11:00:00] 换样人员已确认")

        cleared = db.update_audit_log_note(log_id, "   ")
        self.assertIsNotNone(cleared)
        self.assertIsNone(cleared["note"])
        self.assertIsNone(cleared["note_by"])
        self.assertIsNone(cleared["note_at"])
        self.assertEqual(cleared["message"], before["message"])
        self.assertIsNone(format_audit_note_line(cleared))


class RecorderTest(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        self.factory = FakePVFactory(
            {
                PV_DOOR: 1,
                PV_SHUTTER_ON: 0,
                PV_SHUTTER_OFF: 0,
                PV_GONGKUANG: GONGKUANG,
                PV_RUN_NO: 2274,
                PV_PROPOSAL: "P112026101200001",
                PV_USER_ID: "user-001",
                PV_EXP_DESC: "B04",
                PV_BEAMSIZE: "10X10",
                PV_RUN_START: "2026-12-11 10:00:00",
                PV_RUN_END: "2026-12-11 12:00:00",
                PV_RUNTIME: 7200.0,
                PV_BEAMTIME: 3600.0,
                PV_TOTAL_A: 100.0,
                PV_TOTAL_B: 50.0,
                PV_TOTAL_C: 25.0,
                PV_CTRL_STAT: "RUNNING",
                PV_MAGNET: 1,
                PV_POWER: 200.0,
                PV_FLUX_A: 43.3,
            }
        )
        self.db = AnisDB(":memory:")
        self.recorder = AnisRecorder(
            self.db,
            pv_factory=self.factory,
            clock_ms=self.clock,
            delayed_read_s=0.01,
            connect_timeout=1.0,
        )

    def tearDown(self):
        self.recorder.stop()

    def _fire_and_wait(self, name, value):
        self.factory.fire(name, value, timestamp=self.clock.now_ms / 1000.0)
        self.assertTrue(self.recorder.wait_idle(2.0))
        time.sleep(0.05)
        self.assertTrue(self.recorder.wait_idle(2.0))

    def test_door_and_shutter_state_machine(self):
        self.assertTrue(self.recorder.start())
        self.assertTrue(self.recorder.started)
        self.assertIsNone(self.db.latest_run())
        init_events = [row for row in self.db.list_audit_logs(limit=10)
                       if row["event"] in ("系统启动", "Web服务启动")]
        self.assertEqual(init_events, [])

        door_open_ms = self.clock.now_ms
        self._fire_and_wait(PV_DOOR, 0)
        run = self.db.latest_run()
        self.assertEqual(run["status"], STATUS_SWAPPING)
        self.assertEqual(run["door_open_ms"], door_open_ms)

        self.clock.advance(500)
        door_close_ms = self.clock.now_ms
        self._fire_and_wait(PV_DOOR, 1)
        run = self.db.latest_run()
        self.assertEqual(run["status"], STATUS_WAITING)
        self.assertEqual(run["sample_no"], "B04")
        self.assertEqual(run["door_close_ms"], door_close_ms)
        self.assertEqual(self.db.get_settings()["sample_no"], "B04")

        self.clock.advance(1000)
        self.factory.fire(PV_RUN_NO, 2275)
        t0_ms = self.clock.now_ms
        self._fire_and_wait(PV_SHUTTER_ON, 1)
        run = self.db.latest_run()
        self.assertEqual(run["status"], STATUS_BEAM_ON)
        self.assertEqual(run["t0_ms"], t0_ms)
        self.assertEqual(run["run_no"], 2275)
        self.assertEqual(run["proposal_id"], "P112026101200001")
        self.assertEqual(run["channels"], "4, 1")
        # t0 只锁定样品/工况快照，三路积分注量待 t1 结单时一次性冻结。
        self.assertIsNone(run["fluence_a"])
        self.assertIsNone(run["fluence_b"])
        self.assertIsNone(run["fluence_c"])

        self._fire_and_wait(PV_SHUTTER_ON, 0)
        run = self.db.latest_run()
        self.assertEqual(run["status"], STATUS_BEAM_ON)
        self.assertIsNone(run["t1_ms"])

        changed = "I4II2,-0.22KW,FC:2cm,1W;TF:1cm;M:Off"
        self._fire_and_wait(PV_GONGKUANG, changed)

        self.clock.advance(2600)
        t1_ms = self.clock.now_ms
        self.factory.fire(PV_TOTAL_A, 150.0)
        self.factory.fire(PV_BEAMTIME, 3723.125)
        self.factory.fire(PV_RUN_NO, 2276)
        self._fire_and_wait(PV_SHUTTER_OFF, 1)
        run = self.db.latest_run()
        self.assertEqual(run["status"], STATUS_RUN_END)
        self.assertEqual(run["classification"], STATUS_FORMAL)
        self.assertEqual(run["t1_ms"], t1_ms)
        # duration_s 只冻结 t1 时刻的 SOFT:beamtime 原值，不做任何时间差计算。
        self.assertAlmostEqual(run["duration_s"], 3723.125)
        self.assertAlmostEqual(run["soft_beamtime"], 3723.125)
        # 注量增量与冻结值同源：t0 不记底数，t1 的 150.0 即本 Run 增量。
        self.assertAlmostEqual(run["fluence_delta_a"], 150.0)
        self.assertAlmostEqual(run["fluence_a"], 150.0)
        self.assertEqual(run["user_id"], "user-001")

        logs = self.db.list_audit_logs(limit=100)
        door_msgs = [row["message"] for row in logs if row["event"] in ("屏蔽门开启", "屏蔽门关闭")]
        self.assertIn("屏蔽门开启：散射室进入换样状态", door_msgs)
        self.assertIn("屏蔽门关闭：闭锁复位，进入待出束状态", door_msgs)
        self.assertFalse(any("实验描述" in msg for msg in door_msgs))

        snapshot_log = next(row for row in logs if row["event"] == "Shutter快照锁定")
        self.assertIn("功率 200.00 kW", snapshot_log["message"])
        self.assertNotIn("注量待 t1 冻结", snapshot_log["message"])

        archive_log = next(row for row in logs if row["event"] == "归档")
        self.assertIn("注量(Total / ≥1MeV / ≥10MeV)：150.000 / 50.000 / 25.000", archive_log["message"])
        self.assertNotIn("A/B/C", archive_log["message"])
        self.assertIn("Run #2275", archive_log["message"])

        events = {row["event"] for row in logs}
        for expected in (
            "屏蔽门开启",
            "屏蔽门关闭",
            "Shutter开启 t0",
            "Shutter开启脉冲回落",
            "Shutter关闭 t1",
            "归档",
            "工况切换",
        ):
            self.assertIn(expected, events)
        self.assertNotIn("系统启动", events)

    def test_zero_fluence_is_reported_as_dash_not_zero(self):
        self.assertTrue(self.recorder.start())
        self._fire_and_wait(PV_DOOR, 0)
        self._fire_and_wait(PV_DOOR, 1)
        self.factory.fire(PV_RUN_NO, 2280)
        self._fire_and_wait(PV_SHUTTER_ON, 1)
        self._fire_and_wait(PV_SHUTTER_ON, 0)
        for pv in (PV_TOTAL_A, PV_TOTAL_B, PV_TOTAL_C):
            self.factory.fire(pv, 0.0)
        self.factory.fire(PV_BEAMTIME, 12.5)
        self.factory.fire(PV_RUN_NO, 2281)
        self._fire_and_wait(PV_SHUTTER_OFF, 1)
        run = self.db.latest_run()
        for key in ("fluence_a", "fluence_b", "fluence_c"):
            self.assertIsNone(run[key])
        archive_log = next(
            row for row in self.db.list_audit_logs(limit=100) if row["event"] == "归档"
        )
        self.assertIn("注量(Total / ≥1MeV / ≥10MeV)：-- / -- / --", archive_log["message"])
        self.assertNotIn("0.000 / 0.000 / 0.000", archive_log["message"])

    def test_short_run_without_run_no_increment_is_debug(self):
        self.assertTrue(self.recorder.start())
        self._fire_and_wait(PV_DOOR, 0)
        self._fire_and_wait(PV_DOOR, 1)

    def test_exp_desc_null_falls_back_to_dash(self):
        """exp_desc 为 NULL 时，状态接口不得把占位值当成实验描述。"""
        self.factory.values[PV_EXP_DESC] = "NULL"
        self.assertTrue(self.recorder.start())
        state = self.recorder.snapshot_state()
        self.assertIsNone(state["exp_desc"])
        self.assertIsNone(state["sample_no"])

    def test_exp_desc_value_is_passed_through(self):
        """exp_desc 原值（包括 1211）应同时进入状态与台账字段。"""
        self.factory.values[PV_EXP_DESC] = "1211"
        self.assertTrue(self.recorder.start())
        state = self.recorder.snapshot_state()
        self.assertEqual(state["exp_desc"], "1211")
        self.assertEqual(state["sample_no"], "1211")

        self._fire_and_wait(PV_SHUTTER_ON, 1)
        self.assertEqual(self.db.latest_run()["status"], STATUS_BEAM_ON)
        self._fire_and_wait(PV_SHUTTER_ON, 0)

        self.clock.advance(1000)
        self.factory.fire(PV_BEAMTIME, 18.75)
        self._fire_and_wait(PV_SHUTTER_OFF, 1)
        run = self.db.latest_run()
        self.assertEqual(run["status"], STATUS_RUN_END)
        self.assertEqual(run["classification"], "调试/未启流控")
        self.assertAlmostEqual(run["duration_s"], 18.75)

    def test_door_times_are_not_reused_without_new_door_edge(self):
        """连续 Shutter 周期中间无门动作时，新 Run 的门时间必须为空。"""
        self.assertTrue(self.recorder.start())

        door_open_ms = self.clock.now_ms
        self._fire_and_wait(PV_DOOR, 0)
        self.clock.advance(100)
        door_close_ms = self.clock.now_ms
        self._fire_and_wait(PV_DOOR, 1)

        self.clock.advance(100)
        self.factory.fire(PV_RUN_NO, 2275)
        self._fire_and_wait(PV_SHUTTER_ON, 1)
        self._fire_and_wait(PV_SHUTTER_ON, 0)
        first = self.db.latest_run()
        self.assertEqual(first["door_open_ms"], door_open_ms)
        self.assertEqual(first["door_close_ms"], door_close_ms)
        self.clock.advance(100)
        self.factory.fire(PV_RUN_NO, 2276)
        self._fire_and_wait(PV_SHUTTER_OFF, 1)

        # 第二段直接重开 Shutter，中间没有任何新的屏蔽门边沿。
        self.clock.advance(100)
        self.factory.fire(PV_RUN_NO, 2277)
        self._fire_and_wait(PV_SHUTTER_ON, 1)
        self._fire_and_wait(PV_SHUTTER_OFF, 0)
        second = self.db.latest_run()
        self.assertNotEqual(second["id"], first["id"])
        self.assertIsNone(second["door_open_ms"])
        self.assertIsNone(second["door_close_ms"])

        self._fire_and_wait(PV_SHUTTER_ON, 0)
        self.clock.advance(100)
        self.factory.fire(PV_RUN_NO, 2278)
        self._fire_and_wait(PV_SHUTTER_OFF, 1)
        third = self.db.latest_run()
        self.assertEqual(third["status"], STATUS_RUN_END)
        self.assertEqual(third["classification"], STATUS_FORMAL)
        self.assertIsNone(third["door_open_ms"])
        self.assertIsNone(third["door_close_ms"])

    def test_restart_does_not_reuse_unbound_door_draft(self):
        """重启后遗留的未建单门草稿必须被清理，不能带入下一周期。"""
        db = AnisDB(":memory:")
        db.mark_door_open(1000, "B04")
        self.assertIsNotNone(db.pending_run())

        clock = FakeClock()
        factory = FakePVFactory({
            PV_DOOR: 1,
            PV_SHUTTER_ON: 0,
            PV_SHUTTER_OFF: 0,
            PV_GONGKUANG: GONGKUANG,
            PV_RUN_NO: 2275,
            PV_PROPOSAL: "P112026101200001",
            PV_USER_ID: "user-001",
            PV_EXP_DESC: "B04",
            PV_BEAMSIZE: "10X10",
            PV_RUN_START: "2026-12-11 10:00:00",
            PV_RUN_END: "2026-12-11 12:00:00",
            PV_RUNTIME: 7200.0,
            PV_BEAMTIME: 3600.0,
            PV_TOTAL_A: 150.0,
            PV_TOTAL_B: 60.0,
            PV_TOTAL_C: 30.0,
            PV_CTRL_STAT: "RUNNING",
            PV_MAGNET: 1,
            PV_POWER: 200.0,
            PV_FLUX_A: 43.3,
        })
        recorder = AnisRecorder(db, pv_factory=factory, clock_ms=clock,
                                delayed_read_s=0.01, connect_timeout=0.5)
        try:
            self.assertTrue(recorder.start())
            self.assertIsNone(db.pending_run())

            factory.fire(PV_SHUTTER_ON, 1, timestamp=clock.now_ms / 1000.0)
            self.assertTrue(recorder.wait_idle(2.0))
            time.sleep(0.05)
            self.assertTrue(recorder.wait_idle(2.0))
            run = db.latest_run()
            self.assertIsNone(run["door_open_ms"])
            self.assertIsNone(run["door_close_ms"])
        finally:
            recorder.stop()

    def test_none_beamtime_is_frozen_as_null_duration(self):
        self.assertTrue(self.recorder.start())
        self._fire_and_wait(PV_SHUTTER_ON, 1)
        self._fire_and_wait(PV_SHUTTER_ON, 0)
        self.factory.values[PV_BEAMTIME] = None
        self._fire_and_wait(PV_SHUTTER_OFF, 1)
        run = self.db.latest_run()
        self.assertEqual(run["status"], STATUS_RUN_END)
        self.assertEqual(run["classification"], "调试/未启流控")
        self.assertIsNone(run["duration_s"])

    def test_continuous_pv_and_power_jitter_do_not_log(self):
        """连续模拟量与工况功率小数波动绝不写入 audit_logs。"""
        self.assertTrue(self.recorder.start())
        before = len(self.db.list_audit_logs(1000))

        # 连续量反复波动
        for value in (101.0, 101.5, 102.9, 100.2, 103.7):
            self._fire_and_wait(PV_TOTAL_A, value)
            self._fire_and_wait(PV_TOTAL_B, value / 2)
            self._fire_and_wait(PV_TOTAL_C, value / 4)
        for value in (43.0, 43.7, 44.9, 45.1):
            self._fire_and_wait(PV_FLUX_A, value)
        for value in (199.95, 200.12, 200.4, 199.8):
            self._fire_and_wait(PV_POWER, value)
        for value in (7000.0, 7100.5, 7200.9):
            self._fire_and_wait(PV_RUNTIME, value)
            self._fire_and_wait(PV_BEAMTIME, value / 2)
        # 工况串仅功率变化（孔道/FC/TF/M 不变）
        self._fire_and_wait(PV_GONGKUANG, "I4II1,199.95KW,FC:0cm,0W;TF:0cm;M:On")
        self._fire_and_wait(PV_GONGKUANG, "I4II1,200.12KW,FC:0cm,0W;TF:0cm;M:On")

        after = len(self.db.list_audit_logs(1000))
        self.assertEqual(before, after)
        self.assertFalse(any(
            (row.get("category") == "CONFIG") for row in self.db.list_audit_logs(1000)
        ))


class RecoveryTest(unittest.TestCase):
    """Step 4: 服务重启恢复未结单会话 + 断线重连补边沿。"""

    def test_startup_adopts_already_open_shutter(self):
        """启动时 SHTR_ON=1/SHTRRSH_OFF=0 应立即进入出束态并开始计时。"""
        db = AnisDB(":memory:")
        clock = FakeClock()
        values = self._factory_values()
        values[PV_SHUTTER_ON] = 1
        values[PV_SHUTTER_OFF] = 0
        factory = FakePVFactory(values)
        recorder = AnisRecorder(db, pv_factory=factory, clock_ms=clock,
                                delayed_read_s=0.01, connect_timeout=0.5)
        try:
            self.assertTrue(recorder.start())
            self.assertTrue(recorder.wait_idle(2.0))
            self.assertTrue(recorder.wait_idle(2.0))
            state = recorder.snapshot_state()
            self.assertEqual(state["phase"], "出束辐照中")
            self.assertEqual(state["shtr_on"], 1)
            self.assertEqual(state["shtr_off"], 0)
            self.assertTrue(state["shutter_open"])
            self.assertIsNotNone(state["t0_ms"])

            clock.advance(5000)
            self.assertAlmostEqual(recorder.snapshot_state()["elapsed_s"], 5.0, places=3)

            run = db.latest_run()
            self.assertIsNotNone(run)
            self.assertEqual(run["status"], STATUS_BEAM_ON)
            events = {row["event"] for row in db.list_audit_logs(50)}
            self.assertIn("启动识别开束", events)
        finally:
            recorder.stop()

    def test_transition_state_is_not_beam_on(self):
        """双限位同时为 0 属动作过渡，不应判为出束。"""
        db = AnisDB(":memory:")
        clock = FakeClock()
        values = self._factory_values()
        values[PV_SHUTTER_ON] = 0
        values[PV_SHUTTER_OFF] = 0
        factory = FakePVFactory(values)
        recorder = AnisRecorder(db, pv_factory=factory, clock_ms=clock,
                                delayed_read_s=0.01, connect_timeout=0.5)
        try:
            self.assertTrue(recorder.start())
            state = recorder.snapshot_state()
            self.assertNotEqual(state["phase"], "出束辐照中")
            self.assertFalse(state["shutter_open"])
            self.assertEqual((state["shtr_on"], state["shtr_off"]), (0, 0))
        finally:
            recorder.stop()

    def _factory_values(self):
        return {
            PV_DOOR: 1,
            PV_SHUTTER_ON: 0,
            PV_SHUTTER_OFF: 0,
            PV_GONGKUANG: GONGKUANG,
            PV_RUN_NO: 2275,
            PV_PROPOSAL: "P112026101200001",
            PV_USER_ID: "user-001",
            PV_EXP_DESC: "B04",
            PV_BEAMSIZE: "10X10",
            PV_RUN_START: "2026-12-11 10:00:00",
            PV_RUN_END: "2026-12-11 12:00:00",
            PV_RUNTIME: 7200.0,
            PV_BEAMTIME: 3600.0,
            PV_TOTAL_A: 150.0,
            PV_TOTAL_B: 60.0,
            PV_TOTAL_C: 30.0,
            PV_CTRL_STAT: "RUNNING",
            PV_MAGNET: 1,
            PV_POWER: 200.0,
            PV_FLUX_A: 43.3,
        }

    def test_restore_open_session_after_restart(self):
        db = AnisDB(":memory:")
        clock = FakeClock()
        run_id = db.mark_door_open(clock.now_ms, "B04")
        db.mark_door_closed(clock.advance(100), "B04")
        db.lock_run_snapshot(
            clock.advance(200),
            {
                "run_no": 2275,
                "gongkuang_raw": GONGKUANG,
                "proposal_id": "P112026101200001",
                "exp_desc": "B04",
                "beamsize": "10X10",
                "fluence_a": 100.0,
                "fluence_b": 50.0,
                "fluence_c": 25.0,
            },
        )

        values = self._factory_values()
        values[PV_SHUTTER_ON] = 1   # 重启时快门仍处于开启出束状态
        values[PV_SHUTTER_OFF] = 0
        factory = FakePVFactory(values)
        recorder = AnisRecorder(db, pv_factory=factory, clock_ms=clock,
                                delayed_read_s=0.01, connect_timeout=0.5)
        try:
            self.assertTrue(recorder.start())
            state = recorder.snapshot_state()
            # 恢复后应继续处于出束辐照中，并沿用原 t0
            self.assertEqual(state["phase"], "出束辐照中")
            self.assertEqual(db.get_run(run_id)["t0_ms"], state["t0_ms"])
            events = {row["event"] for row in db.list_audit_logs(50)}
            self.assertIn("会话恢复", events)
        finally:
            recorder.stop()

    def test_reconnect_replays_missed_edge(self):
        db = AnisDB(":memory:")
        clock = FakeClock()
        factory = FakePVFactory(self._factory_values())
        recorder = AnisRecorder(db, pv_factory=factory, clock_ms=clock,
                                delayed_read_s=0.01, connect_timeout=0.5)
        try:
            self.assertTrue(recorder.start())

            # 模拟网关重启：断线
            factory.fire_conn(False)
            self.assertTrue(recorder.wait_idle(2.0))
            # 断线期间门被打开（1 -> 0），恢复后应补上该边沿
            factory.values[PV_DOOR] = 0
            factory.fire_conn(True)
            self.assertTrue(recorder.wait_idle(2.0))
            time.sleep(0.1)
            self.assertTrue(recorder.wait_idle(2.0))

            run = db.latest_run()
            self.assertIsNotNone(run)
            self.assertEqual(run["status"], STATUS_SWAPPING)
            events = {row["event"] for row in db.list_audit_logs(50)}
            self.assertNotIn("断线告警", events)
            self.assertNotIn("断线重连恢复", events)
            self.assertIn("屏蔽门开启", events)
        finally:
            recorder.stop()


class ReadOnlyTest(unittest.TestCase):
    def test_readonly_client_surface_and_env(self):
        self.assertTrue(hasattr(ReadOnlyPVClient, "get"))
        self.assertTrue(hasattr(ReadOnlyPVClient, "add_callback"))
        self.assertFalse(hasattr(ReadOnlyPVClient, "put"))
        self.assertFalse(hasattr(ReadOnlyPVClient, "caput"))

        loaded = load_env_file()
        self.assertEqual(loaded["EPICS_CA_AUTO_ADDR_LIST"], "NO")
        self.assertIn("10.1.8.54:6001", loaded["EPICS_CA_ADDR_LIST"])
        self.assertTrue(
            loaded["LD_LIBRARY_PATH"].startswith("/data/epics/base/lib/linux-x86_64")
        )

    def test_no_put_or_caput_calls_in_project_python(self):
        forbidden = {"put", "caput", "ca_put", "ca_array_put", "ca_array_put_callback"}
        findings = []
        for path in sorted(glob.glob(os.path.join(PROJECT_DIR, "*.py"))):
            with open(path, encoding="utf-8") as handle:
                tree = ast.parse(handle.read(), filename=path)
            for node in ast.walk(tree):
                if isinstance(node, ast.Call):
                    func = node.func
                    name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", None)
                    if name in forbidden:
                        findings.append("%s:%d" % (path, node.lineno))
                elif isinstance(node, ast.ImportFrom):
                    for alias in node.names:
                        if alias.name in forbidden:
                            findings.append("%s:%d" % (path, node.lineno))
        self.assertEqual(findings, [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
