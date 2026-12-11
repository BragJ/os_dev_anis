"""Step 2 离线只读测试：不连接现场 EPICS，不写业务数据库。

运行：/data/dev_anis/venv_anis/bin/python -m unittest -v test_step2_offline
"""

from __future__ import annotations

import ast
import glob
import os
import time
import unittest

from db import (
    STATUS_BEAM_ON,
    STATUS_FORMAL,
    STATUS_SWAPPING,
    STATUS_WAITING,
    AnisDB,
    increment_sample_no,
)
from epics_env import ReadOnlyPVClient, load_env_file
from parser import parse_gongkuang
from recorder import (
    PV_BEAMSIZE,
    PV_CTRL_STAT,
    PV_DOOR,
    PV_EXP_DESC,
    PV_FISSION,
    PV_FLUX,
    PV_GONGKUANG,
    PV_MAGNET,
    PV_POWER,
    PV_PROPOSAL,
    PV_RUN_NO,
    PV_SHUTTER_OFF,
    PV_SHUTTER_ON,
    PV_TOTAL,
    AnisRecorder,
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


class DatabaseTest(unittest.TestCase):
    def test_sample_number_and_run_lifecycle(self):
        self.assertEqual(increment_sample_no("B04"), "B05")
        self.assertEqual(increment_sample_no("B099"), "B100")

        db = AnisDB(":memory:")
        self.assertEqual(db.bump_sample_no(1000), "B05")
        self.assertEqual(db.bump_sample_no(2000), "B06")

        run_id = db.mark_door_open(3000)
        run = db.get_run(run_id)
        self.assertEqual(run["status"], STATUS_SWAPPING)
        self.assertEqual(run["door_open_ms"], 3000)

        db.mark_door_closed(4000, "B06")
        run = db.get_run(run_id)
        self.assertEqual(run["status"], STATUS_WAITING)
        self.assertEqual(run["sample_no"], "B06")
        self.assertEqual(run["door_close_ms"], 4000)

        db.log_event("测试事件", ts_ms=4001, detail="ok", run_id=run_id)
        logs = db.list_audit_logs(limit=5)
        self.assertEqual(logs[0]["event"], "测试事件")
        self.assertEqual(logs[0]["ts_ms"], 4001)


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
                PV_EXP_DESC: "B04",
                PV_BEAMSIZE: "10X10",
                PV_TOTAL: 100.0,
                PV_CTRL_STAT: "RUNNING",
                PV_MAGNET: 1,
                PV_POWER: 200.0,
                PV_FISSION: 2.0,
                PV_FLUX: 43.3,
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
                       if row["event"] == "状态机初始化"]
        self.assertEqual(len(init_events), 1)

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
        self.assertEqual(run["sample_no"], "B05")
        self.assertEqual(run["door_close_ms"], door_close_ms)
        self.assertEqual(self.db.get_setting("sample_no"), "B05")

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
        self.assertAlmostEqual(run["fluence_start"], 100.0)

        self._fire_and_wait(PV_SHUTTER_ON, 0)
        run = self.db.latest_run()
        self.assertEqual(run["status"], STATUS_BEAM_ON)
        self.assertIsNone(run["t1_ms"])

        changed = "I4II2,-0.22KW,FC:2cm,1W;TF:1cm;M:Off"
        self._fire_and_wait(PV_GONGKUANG, changed)

        self.clock.advance(2600)
        t1_ms = self.clock.now_ms
        self.factory.fire(PV_TOTAL, 150.0)
        self.factory.fire(PV_RUN_NO, 2276)
        self._fire_and_wait(PV_SHUTTER_OFF, 1)
        run = self.db.latest_run()
        self.assertEqual(run["status"], STATUS_FORMAL)
        self.assertEqual(run["t1_ms"], t1_ms)
        self.assertAlmostEqual(run["duration_s"], 2.6)
        self.assertAlmostEqual(run["fluence_delta"], 50.0)

        events = {row["event"] for row in self.db.list_audit_logs(limit=100)}
        for expected in (
            "状态机初始化",
            "屏蔽门开启",
            "屏蔽门关闭",
            "Shutter开启 t0",
            "Shutter开启脉冲回落",
            "Shutter关闭 t1",
            "归档",
            "工况解析变化",
        ):
            self.assertIn(expected, events)

    def test_short_run_without_run_no_increment_is_debug(self):
        self.assertTrue(self.recorder.start())
        self._fire_and_wait(PV_DOOR, 0)
        self._fire_and_wait(PV_DOOR, 1)

        self._fire_and_wait(PV_SHUTTER_ON, 1)
        self.assertEqual(self.db.latest_run()["status"], STATUS_BEAM_ON)
        self._fire_and_wait(PV_SHUTTER_ON, 0)

        self.clock.advance(1000)
        self._fire_and_wait(PV_SHUTTER_OFF, 1)
        run = self.db.latest_run()
        self.assertEqual(run["status"], "调试/未启流控")
        self.assertAlmostEqual(run["duration_s"], 1.0)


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
