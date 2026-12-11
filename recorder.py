"""EPICS 异步边沿状态机。

实时链路只通过 ReadOnlyPVClient.get() / add_callback() 读取，回调只负责
入队，所有状态迁移在单一工作线程内串行执行，避免 CA 回调线程做阻塞写库。
"""

from __future__ import annotations

import heapq
import json
import threading
import time
from collections import deque
from dataclasses import dataclass

from db import (
    STATUS_BEAM_ON,
    STATUS_DEBUG,
    STATUS_FORMAL,
    AnisDB,
)
from parser import Gongkuang, parse_gongkuang

PV_DOOR = "EXP_IB1_HC:PPS:ANIS_INDOOR:SW:bi"
PV_SHUTTER_ON = "EXP_TB_SH:Shtr11:SHTR_ON:SW:bi"
PV_SHUTTER_OFF = "EXP_TB_SH:Shtr11:SHTRRSH_OFF:SW:bi"
PV_GONGKUANG = "EXP_IB1_ANIS:proton:gongkuang1:ai"
PV_RUN_NO = "EXP_IB1_ANIS:SOFT:run_no"
PV_PROPOSAL = "EXP_IB1_ANIS:SOFT:proposal_id"
PV_EXP_DESC = "EXP_IB1_ANIS:SOFT:exp_desc"
PV_BEAMSIZE = "EXP_IB1_ANIS:SOFT:beamsize"
PV_TOTAL = "EXP_IB1_ANIS:proton:CalcTotalA:ai"
PV_CTRL_STAT = "EXP_IB1_ANIS:SOFT:ctrl_stat"
PV_MAGNET = "EXP_IB1_ANIS:PSC:BPS01:PwrSt:StaStp"
PV_POWER = "EXP_TB_HC:WR:PBMonitor:ProtonPower3"
PV_FISSION = "EXP_IB1_ANIS:RC1:AuSn:SIGN:ai"
PV_FLUX = "EXP_IB1_ANIS:proton:CalcA:ai"

EDGE_PVS = {PV_DOOR, PV_SHUTTER_ON, PV_SHUTTER_OFF}
MONITORED_PVS = (
    PV_DOOR,
    PV_SHUTTER_ON,
    PV_SHUTTER_OFF,
    PV_GONGKUANG,
    PV_RUN_NO,
    PV_PROPOSAL,
    PV_EXP_DESC,
    PV_BEAMSIZE,
    PV_TOTAL,
    PV_CTRL_STAT,
    PV_MAGNET,
    PV_POWER,
    PV_FISSION,
    PV_FLUX,
)
SNAPSHOT_PVS = (PV_RUN_NO, PV_GONGKUANG, PV_PROPOSAL, PV_EXP_DESC, PV_BEAMSIZE, PV_TOTAL)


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


def _text(value) -> str | None:
    if value is None:
        return None
    return str(value)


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
    exp_desc: str | None
    beamsize: str | None
    fluence_start: float | None
    taken_ms: int


class AnisRecorder:
    """屏蔽门联锁 + 双快门脉冲状态机。"""

    def __init__(
        self,
        db: AnisDB,
        pv_factory=None,
        clock_ms=None,
        delayed_read_s: float = 0.45,
        min_duration_s: float = 2.5,
        connect_timeout: float = 10.0,
    ):
        self.db = db
        self._clock_ms = clock_ms or (lambda: time.time_ns() // 1_000_000)
        self._delayed_read_s = float(delayed_read_s)
        self._min_duration_s = float(min_duration_s)
        self._connect_timeout = float(connect_timeout)
        if pv_factory is None:
            def pv_factory(name):
                from epics_env import ReadOnlyPVClient
                return ReadOnlyPVClient(name)

        self._pv_factory = pv_factory
        self._clients: dict[str, object] = {}
        self._last_values: dict[str, object] = {}
        self._last_gongkuang_fp: tuple | None = None
        self._previous_run_no: float | None = None
        self._active_run: dict | None = None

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
        if self._last_values.get(PV_GONGKUANG) is not None:
            parsed = parse_gongkuang(self._last_values[PV_GONGKUANG])
            self._last_gongkuang_fp = parsed.fingerprint()

        self._started = True
        for name, client in self._clients.items():
            client.add_callback(self._make_callback(name))

        self.db.log_event(
            "状态机初始化",
            ts_ms=self._clock_ms(),
            detail=json.dumps(
                {
                    "connected": all_connected,
                    "baseline": {key: _text(value) for key, value in baseline.items()},
                },
                ensure_ascii=False,
            ),
        )
        return all_connected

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
        self.db.log_event("状态机停止", ts_ms=self._clock_ms())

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
        active = self._active_run or {}
        run_snapshot: RunSnapshot | None = active.get("snapshot")
        t0_ms = active.get("t0_ms")

        if door == 0:
            phase = "换样中"
        elif active and run_snapshot is not None:
            phase = "出束辐照中"
        else:
            phase = "闭锁待命"

        now_ms = self._clock_ms()
        elapsed_s = 0.0
        if t0_ms is not None:
            elapsed_s = max(0.0, (now_ms - int(t0_ms)) / 1000.0)

        ing_total = _as_float(values.get(PV_TOTAL))
        start_total = run_snapshot.fluence_start if run_snapshot else None
        delta_total = None
        if ing_total is not None and start_total is not None:
            delta_total = ing_total - start_total

        parsed = run_snapshot.gongkuang if run_snapshot else None
        if parsed is None and values.get(PV_GONGKUANG) is not None:
            parsed = parse_gongkuang(values[PV_GONGKUANG])
        pending = self.db.pending_run()

        return {
            "phase": phase,
            "server_ms": now_ms,
            "door": door,
            "door_text": {0: "OPEN", 1: "CLOSED"}.get(door),
            "shutter_on": shutter_on,
            "shutter_off": shutter_off,
            "shutter_text": "OPEN" if shutter_on == 1 else "CLOSED",
            "t0_ms": t0_ms,
            "elapsed_s": round(elapsed_s, 3),
            "run_no": run_snapshot.run_no if run_snapshot else _as_float(values.get(PV_RUN_NO)),
            "run_no_live": _as_float(values.get(PV_RUN_NO)),
            "fluence_total": ing_total,
            "fluence_start": start_total,
            "fluence_delta": delta_total,
            "flux": _as_float(values.get(PV_FLUX)),
            "fission": _as_float(values.get(PV_FISSION)),
            "power_kw": _as_float(values.get(PV_POWER)),
            "ctrl_stat": _text(values.get(PV_CTRL_STAT)),
            "magnet": _as_state(values.get(PV_MAGNET)),
            "gongkuang": parsed.as_dict() if parsed else None,
            "proposal_id": run_snapshot.proposal_id if run_snapshot else _text(values.get(PV_PROPOSAL)),
            "exp_desc": run_snapshot.exp_desc if run_snapshot else _text(values.get(PV_EXP_DESC)),
            "beamsize": run_snapshot.beamsize if run_snapshot else _text(values.get(PV_BEAMSIZE)),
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
        except Exception as exc:  # noqa: BLE001 - 单点读取失败不能拖垮状态机
            self.db.log_event(
                "PV读取异常", ts_ms=self._clock_ms(), pv=name, detail=repr(exc)
            )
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
                elif item[0] == "snapshot":
                    self._take_snapshot(*item[1:])
                elif item[0] == "stop":
                    break
            except Exception as exc:  # noqa: BLE001
                self.db.log_event(
                    "状态机异常", ts_ms=self._clock_ms(), detail=repr(exc)
                )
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
            except Exception as exc:  # noqa: BLE001
                self.db.log_event(
                    "状态机异常", ts_ms=self._clock_ms(), detail=repr(exc)
                )

    # --- state transitions ---------------------------------------------
    def _on_pv(self, name: str, value, pv_timestamp, local_ms: int) -> None:
        if value is None:
            return
        previous = self._last_values.get(name)
        if previous == value:
            return

        if name == PV_GONGKUANG:
            self._record_gongkuang(value, local_ms)
            self._log_value_change(name, previous, value, local_ms)
        elif name in EDGE_PVS:
            self._log_value_change(name, previous, value, local_ms)
            prev_state = _as_state(previous)
            new_state = _as_state(value)
            if prev_state is not None and new_state is not None and prev_state != new_state:
                if name == PV_DOOR:
                    self._on_door_edge(prev_state, new_state, local_ms)
                elif name == PV_SHUTTER_ON:
                    self._on_shutter_on_edge(prev_state, new_state, local_ms)
                elif name == PV_SHUTTER_OFF:
                    self._on_shutter_off_edge(prev_state, new_state, local_ms)
        else:
            self._log_value_change(name, previous, value, local_ms)
            if name == PV_RUN_NO:
                self.db.log_event(
                    "Run号变化",
                    ts_ms=local_ms,
                    pv=name,
                    value=value,
                    detail="%r -> %r" % (previous, value),
                )

        self._last_values[name] = value

    def _log_value_change(self, name: str, previous, value, ts_ms: int) -> None:
        event = "PV边沿变化" if name in EDGE_PVS else "PV值变化"
        self.db.log_event(
            event,
            ts_ms=ts_ms,
            pv=name,
            value=value,
            detail="%r -> %r" % (previous, value),
        )

    def _on_door_edge(self, previous: int, current: int, ts_ms: int) -> None:
        if previous == 1 and current == 0:
            run_id = self.db.mark_door_open(ts_ms)
            self.db.log_event(
                "屏蔽门开启",
                ts_ms=ts_ms,
                pv=PV_DOOR,
                value="1 -> 0",
                detail="开门，Run 状态置为换样中",
                run_id=run_id,
            )
        elif previous == 0 and current == 1:
            sample_no = self.db.bump_sample_no(ts_ms)
            run_id = self.db.mark_door_closed(ts_ms, sample_no)
            self.db.log_event(
                "屏蔽门关闭",
                ts_ms=ts_ms,
                pv=PV_DOOR,
                value="0 -> 1",
                detail="关门，样品号自动更新为 %s，Run 状态置为待出束" % sample_no,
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
                detail="建单 t0，%.0f ms 后锁定 Run 快照" % (self._delayed_read_s * 1000),
            )
        elif previous == 1 and current == 0:
            self.db.log_event(
                "Shutter开启脉冲回落",
                ts_ms=ts_ms,
                pv=PV_SHUTTER_ON,
                value="1 -> 0",
                detail="仅记录脉冲回落，不结束 Run",
            )

    def _take_snapshot(self, t0_ms: int) -> None:
        active = self._active_run
        if active is None or active.get("t0_ms") != t0_ms or active.get("snapshot") is not None:
            return

        run_no = _as_float(self._read(PV_RUN_NO))
        gongkuang_raw = _text(self._read(PV_GONGKUANG))
        parsed = self._record_gongkuang(gongkuang_raw, t0_ms)
        proposal_id = _text(self._read(PV_PROPOSAL))
        exp_desc = _text(self._read(PV_EXP_DESC))
        beamsize = _text(self._read(PV_BEAMSIZE))
        fluence_start = _as_float(self._read(PV_TOTAL))

        snapshot = RunSnapshot(
            run_no=run_no,
            gongkuang_raw=gongkuang_raw,
            gongkuang=parsed,
            proposal_id=proposal_id,
            exp_desc=exp_desc,
            beamsize=beamsize,
            fluence_start=fluence_start,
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
                "power_kw": parsed.power_kw if parsed else None,
                "proposal_id": proposal_id,
                "exp_desc": exp_desc,
                "beamsize": beamsize,
                "fluence_start": fluence_start,
            },
        )
        active["run_id"] = run_id
        self.db.log_event(
            "Shutter快照锁定",
            ts_ms=t0_ms,
            pv=PV_RUN_NO,
            value=run_no,
            detail=json.dumps(
                {
                    "run_id": run_id,
                    "gongkuang": parsed.as_dict() if parsed else None,
                    "proposal_id": proposal_id,
                    "exp_desc": exp_desc,
                    "beamsize": beamsize,
                    "fluence_start": fluence_start,
                },
                ensure_ascii=False,
            ),
            run_id=run_id,
        )

    def _on_shutter_off_edge(self, previous: int, current: int, ts_ms: int) -> None:
        if not (previous == 0 and current == 1):
            return
        self.db.log_event(
            "Shutter关闭 t1",
            ts_ms=ts_ms,
            pv=PV_SHUTTER_OFF,
            value="0 -> 1",
            detail="结单 t1",
        )
        active = self._active_run
        if active is None:
            self.db.log_event(
                "结单忽略",
                ts_ms=ts_ms,
                pv=PV_SHUTTER_OFF,
                detail="没有有效的 t0，拒绝归档",
            )
            return

        t0_ms = int(active["t0_ms"])
        if active.get("snapshot") is None:
            self._take_snapshot(t0_ms)
        snapshot: RunSnapshot | None = active.get("snapshot")
        fluence_end = _as_float(self._read(PV_TOTAL))
        run_no_t1 = _as_float(self._read(PV_RUN_NO))
        duration_s = (ts_ms - t0_ms) / 1000.0
        run_no_t0 = snapshot.run_no if snapshot else None
        fluence_start = snapshot.fluence_start if snapshot else None
        fluence_delta = None
        if fluence_start is not None and fluence_end is not None:
            fluence_delta = fluence_end - fluence_start

        incremented = (
            run_no_t0 is not None
            and run_no_t1 is not None
            and run_no_t1 > run_no_t0
        )
        if duration_s < self._min_duration_s or not incremented:
            classification = STATUS_DEBUG
        else:
            classification = STATUS_FORMAL

        run_id = active.get("run_id")
        if run_id is None and snapshot is not None:
            run_id = self.db.lock_run_snapshot(t0_ms, {"run_no": run_no_t0})
        if run_id is None:
            self.db.log_event(
                "归档失败",
                ts_ms=ts_ms,
                pv=PV_SHUTTER_OFF,
                detail="缺少 Run 记录",
            )
            self._active_run = None
            return

        self.db.finalize_run(
            run_id,
            ts_ms,
            duration_s,
            fluence_end,
            classification,
            fluence_delta,
        )
        self.db.log_event(
            "归档",
            ts_ms=ts_ms,
            pv=PV_SHUTTER_OFF,
            value=classification,
            detail=json.dumps(
                {
                    "duration_s": round(duration_s, 3),
                    "run_no_t0": run_no_t0,
                    "run_no_t1": run_no_t1,
                    "run_no_incremented": incremented,
                    "fluence_start": fluence_start,
                    "fluence_end": fluence_end,
                    "fluence_delta": fluence_delta,
                    "classification": classification,
                },
                ensure_ascii=False,
            ),
            run_id=run_id,
        )
        self._previous_run_no = run_no_t1
        self._active_run = None

    def _record_gongkuang(self, raw, ts_ms: int) -> Gongkuang | None:
        if raw is None:
            return None
        parsed = parse_gongkuang(raw)
        fingerprint = parsed.fingerprint()
        if fingerprint != self._last_gongkuang_fp:
            self._last_gongkuang_fp = fingerprint
            self.db.log_event(
                "工况解析变化",
                ts_ms=ts_ms,
                pv=PV_GONGKUANG,
                value=raw,
                detail=json.dumps(parsed.as_dict(), ensure_ascii=False),
            )
        return parsed


__all__ = [
    "AnisRecorder",
    "EDGE_PVS",
    "MONITORED_PVS",
    "PV_BEAMSIZE",
    "PV_DOOR",
    "PV_EXP_DESC",
    "PV_GONGKUANG",
    "PV_PROPOSAL",
    "PV_RUN_NO",
    "PV_SHUTTER_OFF",
    "PV_SHUTTER_ON",
    "PV_TOTAL",
    "RunSnapshot",
    "STATUS_BEAM_ON",
]
