"""EPICS 异步边沿状态机。

实时链路只通过 ReadOnlyPVClient.get() / add_callback() 读取，回调只负责
入队，所有状态迁移在单一工作线程内串行执行，避免 CA 回调线程做阻塞写库。
"""

from __future__ import annotations

import heapq
import json
import re
import threading
import time
from collections import deque
from dataclasses import dataclass

from db import (
    STATUS_BEAM_ON,
    STATUS_DEBUG,
    STATUS_FORMAL,
    STATUS_RUN_END,
    AnisDB,
)
from parser import Gongkuang, parse_gongkuang

PV_DOOR = "EXP_IB1_HC:PPS:ANIS_INDOOR:SW:bi"
PV_SHUTTER_ON = "EXP_TB_SH:Shtr11:SHTR_ON:SW:bi"
PV_SHUTTER_OFF = "EXP_TB_SH:Shtr11:SHTRRSH_OFF:SW:bi"
PV_GONGKUANG = "EXP_IB1_ANIS:proton:gongkuang1:ai"
PV_RUN_NO = "EXP_IB1_ANIS:SOFT:run_no"
PV_PROPOSAL = "EXP_IB1_ANIS:SOFT:proposal_id"
PV_USER_ID = "EXP_IB1_ANIS:SOFT:user_id"
PV_EXP_DESC = "EXP_IB1_ANIS:SOFT:exp_desc"
PV_BEAMSIZE = "EXP_IB1_ANIS:SOFT:beamsize"
PV_RUN_START = "EXP_IB1_ANIS:SOFT:runstarttime"
PV_RUN_END = "EXP_IB1_ANIS:SOFT:runendtime"
PV_RUNTIME = "EXP_IB1_ANIS:SOFT:runtime"
PV_BEAMTIME = "EXP_IB1_ANIS:SOFT:beamtime"
PV_CTRL_STAT = "EXP_IB1_ANIS:SOFT:ctrl_stat"
PV_MAGNET = "EXP_IB1_ANIS:PSC:BPS01:PwrSt:StaStp"
PV_POWER = "EXP_TB_HC:WR:PBMonitor:ProtonPower3"
PV_FLUX_A = "EXP_IB1_ANIS:proton:CalcA:ai"
PV_FLUX_B = "EXP_IB1_ANIS:proton:CalcB:ai"
PV_FLUX_C = "EXP_IB1_ANIS:proton:CalcC:ai"
PV_TOTAL_A = "EXP_IB1_ANIS:proton:CalcTotalA:ai"
PV_TOTAL_B = "EXP_IB1_ANIS:proton:CalcTotalB:ai"
PV_TOTAL_C = "EXP_IB1_ANIS:proton:CalcTotalC:ai"

FLOW_METADATA_PVS = (PV_PROPOSAL, PV_USER_ID, PV_EXP_DESC, PV_BEAMSIZE)
FLOW_METADATA_LABELS = {
    PV_PROPOSAL: "课题编号",
    PV_USER_ID: "用户 ID",
    PV_EXP_DESC: "实验描述",
    PV_BEAMSIZE: "束斑尺寸",
}

# 仅在专用 beamsize PV 为空/离线时，作为工况串的兜底解析。
_GONGKUANG_BEAMSIZE_RE = re.compile(
    r"(?:^|[;,])\s*(?:BEAMSIZE|BEAM_SIZE|BS|束斑)\s*[:=]\s*([^;,\s]+)",
    re.IGNORECASE,
)

EDGE_PVS = {PV_DOOR, PV_SHUTTER_ON, PV_SHUTTER_OFF}

FLUX_PVS = (PV_FLUX_A, PV_FLUX_B, PV_FLUX_C)
TOTAL_PVS = (PV_TOTAL_A, PV_TOTAL_B, PV_TOTAL_C)
FLOW_TIME_PVS = (PV_RUN_START, PV_RUN_END, PV_RUNTIME, PV_BEAMTIME)

# 连续模拟量：数值波动绝不写入 audit_logs（仅进缓存/快照，防刷屏）
CONTINUOUS_PVS = set(FLUX_PVS) | set(TOTAL_PVS) | {PV_POWER, PV_RUNTIME, PV_BEAMTIME}

MONITORED_PVS = (
    PV_DOOR,
    PV_SHUTTER_ON,
    PV_SHUTTER_OFF,
    PV_MAGNET,
    PV_RUN_NO,
    PV_CTRL_STAT,
    PV_PROPOSAL,
    PV_USER_ID,
    PV_EXP_DESC,
    PV_BEAMSIZE,
    PV_RUN_START,
    PV_RUN_END,
    PV_RUNTIME,
    PV_BEAMTIME,
    PV_GONGKUANG,
    PV_POWER,
    PV_FLUX_A,
    PV_FLUX_B,
    PV_FLUX_C,
    PV_TOTAL_A,
    PV_TOTAL_B,
    PV_TOTAL_C,
)
SNAPSHOT_PVS = (
    PV_RUN_NO,
    PV_GONGKUANG,
    PV_PROPOSAL,
    PV_USER_ID,
    PV_EXP_DESC,
    PV_BEAMSIZE,
    PV_RUNTIME,
    PV_BEAMTIME,
    PV_TOTAL_A,
    PV_TOTAL_B,
    PV_TOTAL_C,
)


def _as_state(value) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (int, float)):
        return int(round(float(value)))
    text = str(value).strip().lower()
    if text in {"on", "true", "1", "yes"}:
        return 1
    if text in {"off", "false", "0", "no"}:
        return 0
    try:
        return int(round(float(text)))
    except (TypeError, ValueError):
        return None


def _as_float(value) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _as_positive_fluence(value) -> float | None:
    """归档注量只接受有限非零值；0.0 与读取失败统一视为无有效注量。"""
    number = _as_float(value)
    if number is None:
        return None
    if number != number or number in (float("inf"), float("-inf")):
        return None
    return number if number != 0.0 else None


def _text(value) -> str | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        value = value.decode("utf-8", "replace")
    return str(value)


def _clean_text(value) -> str | None:
    """解码 EPICS 字符串并剔除占位值/空字节，无效值返回 None。"""
    text = _text(value)
    if text is None:
        return None
    text = text.replace("\x00", "").strip().strip("'\"")
    if not text or text.upper() in {"NULL", "N/A", "NONE", "NAN", "UNDEF"}:
        return None
    return text


def _beamsize_from_gongkuang(raw) -> str | None:
    text = _clean_text(raw)
    if not text:
        return None
    match = _GONGKUANG_BEAMSIZE_RE.search(text)
    if not match:
        return None
    return _clean_text(match.group(1))


class _SignalQueue:
    """简单的 FIFO 信号队列，刻意不暴露 put/put_nowait 名称。"""

    def __init__(self):
        self._items = deque()
        self._cond = threading.Condition()
        self._pending = 0
        self._closed = False

    def push(self, item) -> None:
        with self._cond:
            self._items.append(item)
            self._pending += 1
            self._cond.notify()

    def pop(self, timeout: float):
        with self._cond:
            if not self._items:
                self._cond.wait_for(lambda: bool(self._items) or self._closed, timeout)
            if not self._items:
                return None
            item = self._items.popleft()
            self._cond.notify_all()
            return item

    def task_done(self) -> None:
        with self._cond:
            if self._pending > 0:
                self._pending -= 1
            self._cond.notify_all()

    def idle(self) -> bool:
        with self._cond:
            return not self._items and self._pending == 0

    def close(self) -> None:
        with self._cond:
            self._closed = True
            self._cond.notify_all()


@dataclass
class RunSnapshot:
    run_no: float | None
    gongkuang_raw: str | None
    gongkuang: Gongkuang | None
    proposal_id: str | None
    user_id: str | None
    exp_desc: str | None
    beamsize: str | None
    run_start: str | None
    runtime: float | None
    beamtime: float | None
    fluence_a: float | None
    fluence_b: float | None
    fluence_c: float | None
    taken_ms: int


def _as_text_value(value) -> str | None:
    """流控时间等 TEXT 型 PV 统一转字符串，避免浮点尾巴。"""
    if value is None:
        return None
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    text = str(value).strip()
    return text or None


def shutter_is_open(shutter_on, shutter_off) -> bool:
    """中子开关开启态：SHTR_ON=1 且 SHTRRSH_OFF=0。

    两个 PV 是彼此独立的限位状态量，而不是互补的一对脉冲信号：
    - SHTR_ON=1 表示开启限位到位；
    - SHTRRSH_OFF=1 表示关闭限位到位；
    两者同时为 0 属于动作过渡态，此时沿用“未开启”判定。
    """
    return _as_state(shutter_on) == 1 and _as_state(shutter_off) == 0


class AnisRecorder:
    """屏蔽门联锁 + 中子开关双脉冲状态机（只读）。"""

    def __init__(
        self,
        db: AnisDB,
        pv_factory=None,
        clock_ms=None,
        delayed_read_s: float = 0.45,
        connect_timeout: float = 10.0,
        flow_debounce_s: float = 1.5,
    ):
        self.db = db
        self._clock_ms = clock_ms or (lambda: time.time_ns() // 1_000_000)
        self._delayed_read_s = float(delayed_read_s)
        self._connect_timeout = float(connect_timeout)
        if pv_factory is None:
            def pv_factory(name):
                from epics_env import ReadOnlyPVClient
                return ReadOnlyPVClient(name)

        self._pv_factory = pv_factory
        self._clients: dict[str, object] = {}
        self._last_values: dict[str, object] = {}
        self._last_gongkuang_fp: tuple | None = None
        self._last_gongkuang: Gongkuang | None = None
        self._flow_debounce_s = max(0.0, float(flow_debounce_s))
        self._confirmed_flow_values: dict[str, str | None] = {}
        self._pending_flow_changes: dict[str, dict] = {}
        self._flow_change_seq = 0
        self._previous_run_no: float | None = None
        self._active_run: dict | None = None
        self._down_pvs: set[str] = set()
        # 仅保存“当前快门周期内、尚未被 t0 消费”的门边沿。
        # 一旦建单或 t1 结单立即清空，绝不跨 Run 复用。
        self._last_door_open_ms: int | None = None
        self._last_door_close_ms: int | None = None
        self._door_cycle_open = False

        self._queue = _SignalQueue()
        self._heap: list[tuple[float, int, str, tuple]] = []
        self._heap_seq = 0
        self._heap_lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._started = False

    # --- lifecycle -----------------------------------------------------
    def start(self) -> bool:
        if self._started:
            return True
        for name in MONITORED_PVS:
            self._clients[name] = self._pv_factory(name)

        deadline = time.monotonic() + self._connect_timeout
        while time.monotonic() < deadline:
            if all(self._is_connected(pv) for pv in self._clients.values()):
                break
            time.sleep(0.1)
        all_connected = all(self._is_connected(pv) for pv in self._clients.values())

        self._thread = threading.Thread(target=self._worker, name="anis-recorder", daemon=True)
        self._thread.start()

        baseline = {}
        for name, client in self._clients.items():
            value = self._read(name)
            baseline[name] = value
            if value is not None:
                self._last_values[name] = value
        self._previous_run_no = _as_float(self._last_values.get(PV_RUN_NO))
        self._seed_door_timestamps()
        self._seed_flow_metadata_baseline()
        if self._last_values.get(PV_GONGKUANG) is not None:
            parsed = parse_gongkuang(self._last_values[PV_GONGKUANG])
            self._last_gongkuang_fp = parsed.fingerprint()
            self._last_gongkuang = parsed

        self._started = True
        for name, client in self._clients.items():
            client.add_callback(self._make_callback(name))

        self._restore_pending_session()
        self._adopt_running_shutter()
        return all_connected

    def _seed_door_timestamps(self) -> None:
        """服务启动时绝不把历史 Run 的门时间带入下一个快门周期。"""
        self._clear_pending_door_state(discard_drafts=True)

    def _seed_flow_metadata_baseline(self) -> None:
        """启动时记录 DAQ 元数据基线，避免首帧回放被误判为变更。"""
        for name in FLOW_METADATA_PVS:
            self._confirmed_flow_values[name] = _clean_text(self._last_values.get(name))

    def _resolve_beamsize(self, pv_value, gongkuang_raw, *, pv_connected: bool = True) -> str | None:
        """专用 beamsize PV 为唯一权威来源；仅空值/离线时回退工况串。"""
        dedicated = _clean_text(pv_value) if pv_connected else None
        if dedicated:
            return dedicated
        fallback = _beamsize_from_gongkuang(gongkuang_raw)
        if fallback:
            return fallback
        return None

    def _clear_pending_door_state(self, discard_drafts: bool = False) -> None:
        """清零待绑定门时间；必要时同时清理库中未进入 t0 的草稿行。"""
        self._last_door_open_ms = None
        self._last_door_close_ms = None
        self._door_cycle_open = False
        if not discard_drafts:
            return
        try:
            self.db.discard_unstarted_door_drafts()
        except Exception:  # noqa: BLE001
            return

    def _pending_door_snapshot(self) -> tuple[int | None, int | None]:
        """返回本次建单可绑定的门时间，并把该边沿标记为已消费。

        只有同一快门周期内实际捕获到的开门/关门边沿才有效；消费后立即
        清零，保证后续 Run 不会复用历史门时间。
        """
        if not self._door_cycle_open:
            return None, None
        open_ms, close_ms = self._last_door_open_ms, self._last_door_close_ms
        self._clear_pending_door_state()
        return open_ms, close_ms

    def _restore_pending_session(self) -> None:
        """服务重启后恢复未结单的「出束辐照中」会话上下文。"""
        try:
            session = self.db.open_irradiation_session()
        except Exception:  # noqa: BLE001
            return
        if session is None:
            return

        parsed = parse_gongkuang(self._last_values.get(PV_GONGKUANG))
        restored_beamsize = session.get("beamsize") or self._resolve_beamsize(
            self._last_values.get(PV_BEAMSIZE),
            self._last_values.get(PV_GONGKUANG),
            pv_connected=self._is_connected(self._clients.get(PV_BEAMSIZE)),
        )
        snapshot = RunSnapshot(
            run_no=_as_float(session.get("run_no")),
            gongkuang_raw=session.get("gongkuang_raw"),
            gongkuang=parsed,
            proposal_id=session.get("proposal_id"),
            user_id=session.get("user_id"),
            exp_desc=_clean_text(self._last_values.get(PV_EXP_DESC)) or _clean_text(session.get("exp_desc")),
            beamsize=restored_beamsize,
            run_start=session.get("soft_runstarttime"),
            runtime=_as_float(session.get("soft_runtime")),
            beamtime=_as_float(session.get("soft_beamtime")),
            fluence_a=_as_float(session.get("fluence_a")),
            fluence_b=_as_float(session.get("fluence_b")),
            fluence_c=_as_float(session.get("fluence_c")),
            taken_ms=session.get("t0_ms"),
        )
        self._active_run = {
            "t0_ms": int(session["t0_ms"]),
            "snapshot": snapshot,
            "run_id": int(session["id"]),
            "restored": True,
        }
        self._previous_run_no = _as_float(session.get("run_no"))
        self.db.mark_session_recovered(int(session["id"]))
        self.db.log_event(
            "会话恢复",
            ts_ms=self._clock_ms(),
            pv=PV_RUN_NO,
            value=session.get("run_no"),
            category="SHUTTER",
            message="服务重启恢复出束会话：Run #%s，样品 %s，t0 沿用历史记录，继续累计计时与注量"
                    % ("--" if session.get("run_no") is None else int(session["run_no"]),
                       session.get("sample_no") or "--"),
            run_id=int(session["id"]),
        )

    def _adopt_running_shutter(self) -> None:
        """启动时若现场已开束，则立即进入出束态，而不是等下一次上升沿。

        服务重启期间 SHTR_ON 可能一直是 1，回调不会产生 0→1 边沿；若不在此
        补判，界面会长期误显示为停束，计时也不会启动。
        """
        if not shutter_is_open(self._last_values.get(PV_SHUTTER_ON),
                               self._last_values.get(PV_SHUTTER_OFF)):
            return
        if self._active_run is not None:
            return  # 已由 _restore_pending_session 恢复未结单会话

        ts_ms = self._clock_ms()
        self._active_run = {"t0_ms": ts_ms, "snapshot": None, "run_id": None, "adopted": True}
        self._schedule_snapshot(ts_ms)
        self.db.log_event(
            "启动识别开束",
            ts_ms=ts_ms,
            pv=PV_SHUTTER_ON,
            value="1",
            category="SHUTTER",
            message="服务启动检测到中子开关已处于开启态（SHTR_ON=1 / SHTRRSH_OFF=0），"
                    "立即进入出束辐照中并建立计时",
        )

    def stop(self, timeout: float = 2.0) -> None:
        if not self._started:
            return
        self._stop.set()
        self._queue.close()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
        for client in self._clients.values():
            detach = object.__getattribute__(client, "_detach_callbacks") if hasattr(
                type(client), "_detach_callbacks"
            ) else None
            if callable(detach):
                detach()
        self._started = False

    @property
    def started(self) -> bool:
        return self._started

    def wait_idle(self, timeout: float = 2.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self._heap_lock:
                heap_empty = not self._heap
            if self._queue.idle() and heap_empty:
                return True
            time.sleep(0.01)
        return False

    def snapshot_state(self) -> dict:
        """供 API 使用的只读实时快照，不触发额外 PV 读取。"""
        values = dict(self._last_values)
        door = _as_state(values.get(PV_DOOR))
        shutter_on = _as_state(values.get(PV_SHUTTER_ON))
        shutter_off = _as_state(values.get(PV_SHUTTER_OFF))
        shutter_open = shutter_is_open(shutter_on, shutter_off)
        active = self._active_run or {}
        run_snapshot: RunSnapshot | None = active.get("snapshot")
        t0_ms = active.get("t0_ms")

        if door == 0:
            phase = "换样中"
        elif shutter_open:
            phase = "出束辐照中"
        else:
            phase = "闭锁待命"

        now_ms = self._clock_ms()
        elapsed_s = 0.0
        if t0_ms is not None:
            elapsed_s = max(0.0, (now_ms - int(t0_ms)) / 1000.0)

        fluence = {
            "a": _as_float(values.get(PV_TOTAL_A)),
            "b": _as_float(values.get(PV_TOTAL_B)),
            "c": _as_float(values.get(PV_TOTAL_C)),
        }
        start_fluence = {
            "a": run_snapshot.fluence_a if run_snapshot else None,
            "b": run_snapshot.fluence_b if run_snapshot else None,
            "c": run_snapshot.fluence_c if run_snapshot else None,
        }
        delta_fluence = {}
        for channel in ("a", "b", "c"):
            end, start = fluence[channel], start_fluence[channel]
            delta_fluence[channel] = (end - start) if (end is not None and start is not None) else None

        parsed = run_snapshot.gongkuang if run_snapshot else None
        if parsed is None and values.get(PV_GONGKUANG) is not None:
            parsed = parse_gongkuang(values[PV_GONGKUANG])
        live_beamsize = self._resolve_beamsize(
            values.get(PV_BEAMSIZE),
            values.get(PV_GONGKUANG),
            pv_connected=self._is_connected(self._clients.get(PV_BEAMSIZE)),
        )
        pending = self.db.pending_run()

        return {
            "phase": phase,
            "server_ms": now_ms,
            "door": door,
            "door_text": {0: "OPEN", 1: "CLOSED"}.get(door),
            "shutter_on": shutter_on,
            "shutter_off": shutter_off,
            "shtr_on": 1 if shutter_on == 1 else 0,
            "shtr_off": 1 if shutter_off == 1 else 0,
            "shutter_open": shutter_open,
            "shutter_text": "OPEN" if shutter_open else "CLOSED",
            "t0_ms": t0_ms,
            "elapsed_s": round(elapsed_s, 3),
            "run_no": run_snapshot.run_no if run_snapshot else _as_float(values.get(PV_RUN_NO)),
            "run_no_live": _as_float(values.get(PV_RUN_NO)),
            "flux_a": _as_float(values.get(PV_FLUX_A)),
            "flux_b": _as_float(values.get(PV_FLUX_B)),
            "flux_c": _as_float(values.get(PV_FLUX_C)),
            "fluence_a": fluence["a"],
            "fluence_b": fluence["b"],
            "fluence_c": fluence["c"],
            "fluence_start_a": start_fluence["a"],
            "fluence_start_b": start_fluence["b"],
            "fluence_start_c": start_fluence["c"],
            "fluence_delta_a": delta_fluence["a"],
            "fluence_delta_b": delta_fluence["b"],
            "fluence_delta_c": delta_fluence["c"],
            "power_kw": _as_float(values.get(PV_POWER)),
            "ctrl_stat": _text(values.get(PV_CTRL_STAT)),
            "magnet": _as_state(values.get(PV_MAGNET)),
            "user_id": _text(values.get(PV_USER_ID)),
            "soft_runstarttime": _as_text_value(values.get(PV_RUN_START)),
            "soft_runendtime": _as_text_value(values.get(PV_RUN_END)),
            "soft_runtime": _as_float(values.get(PV_RUNTIME)),
            "soft_beamtime": _as_float(values.get(PV_BEAMTIME)),
            "gongkuang": parsed.as_dict() if parsed else None,
            "proposal_id": run_snapshot.proposal_id if run_snapshot else _text(values.get(PV_PROPOSAL)),
            "exp_desc": _clean_text(values.get(PV_EXP_DESC)),
            "sample_no": _clean_text(values.get(PV_EXP_DESC)),
            "beamsize": run_snapshot.beamsize if run_snapshot else live_beamsize,
            "pending_run_id": pending["id"] if pending else None,
            "pending_sample_no": pending.get("sample_no") if pending else None,
            "values": dict(values),
            "connected": {name: self._is_connected(client)
                          for name, client in self._clients.items()},
        }

    # --- callback / worker ---------------------------------------------
    def _make_callback(self, name: str):
        def callback(**kwargs):
            if self._stop.is_set():
                return
            value = kwargs.get("value", kwargs.get("char_value"))
            # pv.connect 回调：len(kwargs)==1 且带 conn 字段（pyepics 断线重连）
            if "conn" in kwargs:
                self._queue.push(("conn", name, kwargs.get("conn"), self._clock_ms()))
                return
            self._queue.push(("pv", name, value, kwargs.get("timestamp"), self._clock_ms()))

        return callback

    def _read(self, name: str, as_string: bool = False):
        # ReadOnlyPVClient 对外只暴露 get()/add_callback()，连接状态通过读取探测。
        client = self._clients.get(name)
        if client is None:
            return None
        try:
            if as_string:
                return client.get(as_string=True, timeout=2.0)
            return client.get(timeout=2.0)
        except Exception:  # noqa: BLE001 - 单点读取失败不能拖垮状态机
            return None

    @staticmethod
    def _is_connected(client) -> bool:
        try:
            return bool(object.__getattribute__(client, "_pv").connected)
        except AttributeError:
            pass
        try:
            return bool(object.__getattribute__(client, "connected"))
        except Exception:  # noqa: BLE001
            return False

    def _schedule_snapshot(self, t0_ms: int) -> None:
        with self._heap_lock:
            self._heap_seq += 1
            heapq.heappush(
                self._heap,
                (time.monotonic() + self._delayed_read_s, self._heap_seq, "snapshot", (t0_ms,)),
            )

    def _worker(self) -> None:
        while not self._stop.is_set():
            self._process_due()
            with self._heap_lock:
                wait = 0.2
                if self._heap:
                    wait = min(0.2, max(0.0, self._heap[0][0] - time.monotonic()))
            item = self._queue.pop(timeout=wait)
            if item is None:
                continue
            try:
                if item[0] == "pv":
                    self._on_pv(*item[1:])
                elif item[0] == "conn":
                    self._on_connection(*item[1:])
                elif item[0] == "snapshot":
                    self._take_snapshot(*item[1:])
                elif item[0] == "stop":
                    break
            except Exception:  # noqa: BLE001
                continue
            finally:
                self._queue.task_done()

    def _process_due(self) -> None:
        while True:
            with self._heap_lock:
                if not self._heap or self._heap[0][0] > time.monotonic():
                    return
                _, _, kind, args = heapq.heappop(self._heap)
            try:
                if kind == "snapshot":
                    self._take_snapshot(*args)
                elif kind == "flow_confirm":
                    self._confirm_flow_change(*args)
            except Exception:  # noqa: BLE001
                continue

    # --- state transitions ---------------------------------------------
    def _on_connection(self, name: str, connected, ts_ms: int) -> None:
        """处理 pyepics 断线/重连回调，重连后用最新值补回丢失的边沿。"""
        if connected:
            self._down_pvs.discard(name)
            value = self._read(name)
            if value is not None and self._last_values.get(name) != value:
                self._queue.push(("pv", name, value, None, ts_ms))
            elif value is not None:
                # 无变化，用重放值补一次单调检查
                self._queue.push(("pv", name, value, None, ts_ms))
        else:
            self._down_pvs.add(name)

    def _on_pv(self, name: str, value, pv_timestamp, local_ms: int) -> None:
        if value is None:
            return
        previous = self._last_values.get(name)
        if previous == value and name not in EDGE_PVS:
            if name in CONTINUOUS_PVS:
                self._last_values[name] = value
            return
        if previous == value:
            # 边沿 PV 值未变时仍需比较状态，避免重连后首帧被吞
            if _as_state(previous) == _as_state(value):
                return

        if name == PV_GONGKUANG:
            self._record_gongkuang(value, local_ms)
        elif name in EDGE_PVS:
            prev_state = _as_state(previous)
            new_state = _as_state(value)
            if prev_state is not None and new_state is not None and prev_state != new_state:
                if name == PV_DOOR:
                    self._on_door_edge(prev_state, new_state, local_ms)
                elif name == PV_SHUTTER_ON:
                    self._on_shutter_on_edge(prev_state, new_state, local_ms)
                elif name == PV_SHUTTER_OFF:
                    self._on_shutter_off_edge(prev_state, new_state, local_ms)
        elif name == PV_RUN_NO:
            self._on_run_no_change(previous, value, local_ms)
        elif name in FLOW_METADATA_PVS:
            self._on_flow_config_change(name, previous, value, local_ms)
        else:
            # 其余为连续模拟量（三路通量/注量、功率、流控时间等），只更新缓存不写库。
            pass

        self._last_values[name] = value

    def _on_run_no_change(self, previous, value, ts_ms: int) -> None:
        old_no = _as_float(previous)
        new_no = _as_float(value)
        if new_no is None:
            return
        if old_no is not None and new_no <= old_no:
            return  # 只有递增才代表新的流控 Run 锁定
        self.db.log_event(
            "流控 Run 锁定",
            ts_ms=ts_ms,
            pv=PV_RUN_NO,
            value=value,
            category="DAQ",
            message="流控 Run 号递增锁定：%s → %s"
                    % ("--" if old_no is None else int(old_no), int(new_no)),
        )

    def _on_flow_config_change(self, name: str, previous, value, ts_ms: int) -> None:
        clean_value = _clean_text(value)
        if clean_value is None:
            return
        if name not in self._confirmed_flow_values:
            self._confirmed_flow_values[name] = _clean_text(previous)
        confirmed = self._confirmed_flow_values.get(name)
        if confirmed is None:
            self._confirmed_flow_values[name] = clean_value
            self._pending_flow_changes.pop(name, None)
            return
        if clean_value == confirmed:
            self._pending_flow_changes.pop(name, None)
            return

        self._flow_change_seq += 1
        token = self._flow_change_seq
        self._pending_flow_changes[name] = {
            "value": value,
            "clean_value": clean_value,
            "ts_ms": int(ts_ms),
            "token": token,
        }
        if self._flow_debounce_s <= 0:
            self._confirm_flow_change(name, token)
            return
        self._schedule_flow_confirm(name, token)

    def _schedule_flow_confirm(self, name: str, token: int) -> None:
        with self._heap_lock:
            self._heap_seq += 1
            heapq.heappush(
                self._heap,
                (
                    time.monotonic() + self._flow_debounce_s,
                    self._heap_seq,
                    "flow_confirm",
                    (name, token),
                ),
            )

    def _confirm_flow_change(self, name: str, token: int) -> None:
        pending = self._pending_flow_changes.get(name)
        if not pending or int(pending.get("token") or -1) != int(token):
            return
        clean_value = pending.get("clean_value")
        confirmed = self._confirmed_flow_values.get(name)
        if not clean_value or clean_value == confirmed:
            self._pending_flow_changes.pop(name, None)
            return
        self._confirmed_flow_values[name] = clean_value
        self._pending_flow_changes.pop(name, None)
        label = FLOW_METADATA_LABELS.get(name, "流控信息")
        self.db.log_event(
            "%s变更" % label,
            ts_ms=int(pending.get("ts_ms") or self._clock_ms()),
            pv=name,
            value=pending.get("value"),
            category="DAQ",
            message="%s由 %s 变更为 %s" % (label, confirmed or "--", clean_value),
        )

    def _on_door_edge(self, previous: int, current: int, ts_ms: int) -> None:
        # 只有“上一 Run 已 t1 结束、下一 Run 尚未 t0 开始”的窗口内，
        # 门边沿才可能属于下一个 Run；出束期间的门动作只记录日志，
        # 不更新待绑定缓存，也不创建草稿行。
        can_bind_next_run = self._active_run is None
        sample_no = _clean_text(self._read(PV_EXP_DESC))
        run_id = None
        if can_bind_next_run:
            if previous == 1 and current == 0:
                run_id = self.db.mark_door_open(ts_ms, sample_no)
            elif previous == 0 and current == 1:
                run_id = self.db.mark_door_closed(ts_ms, sample_no)
        if previous == 1 and current == 0:
            if can_bind_next_run:
                self._last_door_open_ms = int(ts_ms)
                self._door_cycle_open = True
            self.db.log_event(
                "屏蔽门开启",
                ts_ms=ts_ms,
                pv=PV_DOOR,
                value="1 -> 0",
                category="DOOR",
                message="屏蔽门开启：散射室进入换样状态",
                run_id=run_id,
            )
        elif previous == 0 and current == 1:
            if can_bind_next_run:
                self._last_door_close_ms = int(ts_ms)
                self._door_cycle_open = True
            self.db.log_event(
                "屏蔽门关闭",
                ts_ms=ts_ms,
                pv=PV_DOOR,
                value="0 -> 1",
                category="DOOR",
                message="屏蔽门关闭：闭锁复位，进入待出束状态",
                run_id=run_id,
            )

    def _on_shutter_on_edge(self, previous: int, current: int, ts_ms: int) -> None:
        if previous == 0 and current == 1:
            self._active_run = {"t0_ms": ts_ms, "snapshot": None, "run_id": None}
            self._schedule_snapshot(ts_ms)
            self.db.log_event(
                "Shutter开启 t0",
                ts_ms=ts_ms,
                pv=PV_SHUTTER_ON,
                value="0 -> 1",
                category="SHUTTER",
                message="中子开关开启（t0）：建立 Run 开始记录，锁定样品与工况快照",
            )
        elif previous == 1 and current == 0:
            self.db.log_event(
                "Shutter开启脉冲回落",
                ts_ms=ts_ms,
                pv=PV_SHUTTER_ON,
                value="1 -> 0",
                category="SHUTTER",
                message="中子开关开启脉冲回落：开启限位复位，Run 是否结束以关闭限位 SHTRRSH_OFF=1 为准",
            )

    def _take_snapshot(self, t0_ms: int) -> None:
        active = self._active_run
        if active is None or active.get("t0_ms") != t0_ms or active.get("snapshot") is not None:
            return

        run_no = _as_float(self._read(PV_RUN_NO))
        gongkuang_raw = _text(self._read(PV_GONGKUANG))
        parsed = self._record_gongkuang(gongkuang_raw, t0_ms)
        proposal_id = _text(self._read(PV_PROPOSAL))
        user_id = _text(self._read(PV_USER_ID))
        exp_desc = _clean_text(self._read(PV_EXP_DESC))
        beamsize = self._resolve_beamsize(
            self._read(PV_BEAMSIZE),
            gongkuang_raw,
            pv_connected=self._is_connected(self._clients.get(PV_BEAMSIZE)),
        )
        run_start = _as_text_value(self._read(PV_RUN_START))
        runtime = _as_float(self._read(PV_RUNTIME))
        beamtime = _as_float(self._read(PV_BEAMTIME))
        power_kw = _as_float(self._read(PV_POWER))
        # 三档积分注量每个 Run 由 0 重新累积，t0 不采起始底数，留待 t1 冻结。
        door_open_ms, door_close_ms = self._pending_door_snapshot()

        snapshot = RunSnapshot(
            run_no=run_no,
            gongkuang_raw=gongkuang_raw,
            gongkuang=parsed,
            proposal_id=proposal_id,
            user_id=user_id,
            exp_desc=exp_desc,
            beamsize=beamsize,
            run_start=run_start,
            runtime=runtime,
            beamtime=beamtime,
            fluence_a=None,
            fluence_b=None,
            fluence_c=None,
            taken_ms=t0_ms,
        )
        active["snapshot"] = snapshot
        run_id = self.db.lock_run_snapshot(
            t0_ms,
            {
                "run_no": run_no,
                "gongkuang_raw": gongkuang_raw,
                "code": parsed.code if parsed else None,
                "channels": parsed.channel_combo if parsed else None,
                "fc": parsed.fc if parsed else None,
                "tf": parsed.tf if parsed else None,
                "magnet": parsed.magnet if parsed else None,
                "power_kw": power_kw,
                "proposal_id": proposal_id,
                "user_id": user_id,
                "exp_desc": exp_desc,
                "sample_no": exp_desc,
                "beamsize": beamsize,
                "soft_runstarttime": run_start,
                "soft_runtime": runtime,
                "soft_beamtime": beamtime,
                "door_open_ms": door_open_ms,
                "door_close_ms": door_close_ms,
            },
        )
        active["run_id"] = run_id
        self.db.log_event(
            "Shutter快照锁定",
            ts_ms=t0_ms,
            pv=PV_RUN_NO,
            value=run_no,
            category="SHUTTER",
            message="Run #%s 快照锁定：样品 %s，课题 %s，孔道 %s，束斑 %s，功率 %s kW"
                    % ("--" if run_no is None else int(run_no), exp_desc or "--",
                       proposal_id or "--", parsed.channel_label if parsed else "--",
                       beamsize or "--",
                       "--" if power_kw is None else "%.2f" % power_kw),
            run_id=run_id,
        )

    def _on_shutter_off_edge(self, previous: int, current: int, ts_ms: int) -> None:
        if not (previous == 0 and current == 1):
            return
        # 关闭限位到位时，开启限位应已复位；用原始 PV 复判，避免双脉冲不同步造成误结单
        if _as_state(self._last_values.get(PV_SHUTTER_ON)) == 1:
            self.db.log_event(
                "关闭限位忽略",
                ts_ms=ts_ms,
                pv=PV_SHUTTER_OFF,
                value="0 -> 1",
                category="INTERLOCK",
                message="联锁告警：关闭限位到位但开启限位仍为 1，判定为动作过渡，暂不结单",
            )
            return
        self.db.log_event(
            "Shutter关闭 t1",
            ts_ms=ts_ms,
            pv=PV_SHUTTER_OFF,
            value="0 -> 1",
            category="SHUTTER",
            message="中子开关关闭（t1）：准备结单并归档 Run",
        )
        active = self._active_run
        if active is None:
            self.db.log_event(
                "结单忽略",
                ts_ms=ts_ms,
                pv=PV_SHUTTER_OFF,
                category="INTERLOCK",
                message="联锁告警：收到中子开关关闭脉冲但没有有效 t0，拒绝归档",
            )
            self._clear_pending_door_state(discard_drafts=True)
            return

        t0_ms = int(active["t0_ms"])
        if active.get("snapshot") is None:
            self._take_snapshot(t0_ms)
        snapshot: RunSnapshot | None = active.get("snapshot")
        run_no_t1 = _as_float(self._read(PV_RUN_NO))
        duration_s = _as_float(self._read(PV_BEAMTIME))
        run_no_t0 = snapshot.run_no if snapshot else None

        # 关闭瞬间读取三档积分注量；0.0 / 读取失败视为无有效注量，台账与日志统一显示为 None。
        frozen = {
            "a": _as_positive_fluence(self._read(PV_TOTAL_A)),
            "b": _as_positive_fluence(self._read(PV_TOTAL_B)),
            "c": _as_positive_fluence(self._read(PV_TOTAL_C)),
        }

        incremented = (
            run_no_t0 is not None
            and run_no_t1 is not None
            and run_no_t1 > run_no_t0
        )
        if not incremented:
            classification = STATUS_DEBUG
        else:
            classification = STATUS_FORMAL
        run_status = STATUS_RUN_END

        run_id = active.get("run_id")
        if run_id is None and snapshot is not None:
            run_id = self.db.lock_run_snapshot(t0_ms, {"run_no": run_no_t0})
        if run_id is None:
            self.db.log_event(
                "归档失败",
                ts_ms=ts_ms,
                pv=PV_SHUTTER_OFF,
                category="INTERLOCK",
                message="联锁告警：缺少对应 Run 记录，归档失败",
            )
            self._active_run = None
            return

        # delta 列与冻结值同步写入，避免沿用“需先记 t0 差值”的旧语义。
        self.db.finalize_run(
            run_id,
            ts_ms,
            duration_s,
            classification,
            fluence_end_a=frozen["a"],
            fluence_end_b=frozen["b"],
            fluence_end_c=frozen["c"],
            fluence_delta_a=frozen["a"],
            fluence_delta_b=frozen["b"],
            fluence_delta_c=frozen["c"],
            soft_runendtime=_as_text_value(self._read(PV_RUN_END)),
            soft_runtime=_as_float(self._read(PV_RUNTIME)),
            soft_beamtime=duration_s,
        )
        self.db.log_event(
            "归档",
            ts_ms=ts_ms,
            pv=PV_SHUTTER_OFF,
            value=run_status,
            category="SHUTTER",
            message="Run #%s 已归档：束流时长 %s s，注量(Total / ≥1MeV / ≥10MeV)：%s / %s / %s (10^9 n/cm²)，%s"
                    % ("--" if run_no_t0 is None else int(run_no_t0),
                       "--" if duration_s is None else "%.1f" % duration_s,
                       "--" if frozen["a"] is None else "%.3f" % frozen["a"],
                       "--" if frozen["b"] is None else "%.3f" % frozen["b"],
                       "--" if frozen["c"] is None else "%.3f" % frozen["c"],
                       run_status),
            run_id=run_id,
        )
        self._previous_run_no = run_no_t1
        self._active_run = None
        self._clear_pending_door_state(discard_drafts=True)

    def _record_gongkuang(self, raw, ts_ms: int) -> Gongkuang | None:
        if raw is None:
            return None
        parsed = parse_gongkuang(raw)
        fingerprint = parsed.fingerprint()
        if fingerprint != self._last_gongkuang_fp:
            previous = self._last_gongkuang
            self._last_gongkuang_fp = fingerprint
            self._last_gongkuang = parsed
            if previous is not None and previous.ok and parsed.ok:
                changes = []
                if previous.channel_combo != parsed.channel_combo:
                    changes.append("孔道 %s → %s"
                                   % (previous.channel_label, parsed.channel_label))
                if previous.fc != parsed.fc:
                    changes.append("FC %s → %s" % (previous.fc or "--", parsed.fc or "--"))
                if previous.tf != parsed.tf:
                    changes.append("TF %s → %s" % (previous.tf or "--", parsed.tf or "--"))
                if previous.magnet != parsed.magnet:
                    changes.append("磁铁电源状态 %s → %s"
                                   % (previous.magnet or "--", parsed.magnet or "--"))
                if changes:
                    self.db.log_event(
                        "工况切换",
                        ts_ms=ts_ms,
                        pv=PV_GONGKUANG,
                        value=parsed.code,
                        category="CONFIG",
                        message="综合工况切换：" + "；".join(changes),
                    )
            elif parsed.ok:
                self.db.log_event(
                    "工况基线锁定",
                    ts_ms=ts_ms,
                    pv=PV_GONGKUANG,
                    value=parsed.code,
                    category="CONFIG",
                    message="综合工况基线：孔道 %s，FC %s，TF %s，磁铁电源 %s"
                            % (parsed.channel_label, parsed.fc or "--",
                               parsed.tf or "--", parsed.magnet or "--"),
                )
        return parsed


__all__ = [
    "AnisRecorder",
    "CONTINUOUS_PVS",
    "EDGE_PVS",
    "FLOW_TIME_PVS",
    "FLUX_PVS",
    "MONITORED_PVS",
    "TOTAL_PVS",
    "PV_BEAMSIZE",
    "PV_BEAMTIME",
    "PV_CTRL_STAT",
    "PV_DOOR",
    "PV_EXP_DESC",
    "PV_FLUX_A",
    "PV_FLUX_B",
    "PV_FLUX_C",
    "PV_GONGKUANG",
    "PV_MAGNET",
    "PV_POWER",
    "PV_PROPOSAL",
    "PV_RUN_NO",
    "PV_RUN_END",
    "PV_RUN_START",
    "PV_RUNTIME",
    "PV_SHUTTER_OFF",
    "PV_SHUTTER_ON",
    "PV_TOTAL_A",
    "PV_TOTAL_B",
    "PV_TOTAL_C",
    "PV_USER_ID",
    "RunSnapshot",
    "STATUS_BEAM_ON",
]
