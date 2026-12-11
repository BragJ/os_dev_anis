"""ANIS BL11 By-Shutter 记录中枢 Web 服务。

固定监听 0.0.0.0:8011，启动前显式检查端口占用（绝不触碰 8000）。
所有 PV 访问经由 ReadOnlyPVClient，仅 get()/add_callback()。
所有本地写入只落在 /data/dev_anis/data/anis.db。
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import socket
import sys
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, Response
from pydantic import BaseModel, Field

from db import AnisDB, now_ms
from epics_env import ReadOnlyPVClient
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
INDEX_FILE = os.path.join(PROJECT_DIR, "index.html")
EXPORT_DIR = os.path.join(PROJECT_DIR, "data", "exports")
HOST = "0.0.0.0"
PORT = 8011

PV_DEFS = [
    ("door", "屏蔽门状态", PV_DOOR),
    ("shutter_on", "快门开位脉冲", PV_SHUTTER_ON),
    ("shutter_off", "快门关位脉冲", PV_SHUTTER_OFF),
    ("gongkuang", "综合工况串", PV_GONGKUANG),
    ("run_no", "流控Run号", PV_RUN_NO),
    ("proposal_id", "课题编号", PV_PROPOSAL),
    ("exp_desc", "样品标识", PV_EXP_DESC),
    ("beamsize", "束斑尺寸", PV_BEAMSIZE),
    ("ctrl_stat", "流控状态", PV_CTRL_STAT),
    ("magnet", "磁铁电源状态", PV_MAGNET),
    ("power", "打靶功率", PV_POWER),
    ("fission", "裂变室信号", PV_FISSION),
    ("flux", "实时通量率", PV_FLUX),
    ("fluence_total", "积分中子注量", PV_TOTAL),
]

CSV_COLUMNS = [
    ("id", "记录ID"),
    ("run_no", "Run号"),
    ("sample_no", "样品标识"),
    ("status", "状态"),
    ("classification", "分类"),
    ("proposal_id", "课题编号"),
    ("beamsize", "束斑尺寸"),
    ("code", "孔道编码"),
    ("channels", "孔道组合"),
    ("power_kw", "打靶功率kW"),
    ("door_open_ms", "屏蔽门开启"),
    ("door_close_ms", "屏蔽门关闭"),
    ("t0_ms", "Shutter开启t0"),
    ("t1_ms", "Shutter关闭t1"),
    ("duration_s", "时长s"),
    ("fluence_start", "初始注量"),
    ("fluence_end", "结束注量"),
    ("fluence_delta", "注量增量"),
    ("confirmed", "核签"),
    ("confirmed_by", "核签人"),
]


def ms_to_text(value) -> str:
    if value in (None, ""):
        return ""
    try:
        stamp = datetime.fromtimestamp(int(value) / 1000.0, tz=timezone.utc).astimezone()
        return stamp.strftime("%Y-%m-%d %H:%M:%S.") + "%03d" % (int(value) % 1000)
    except (TypeError, ValueError, OSError):
        return str(value)


def port_is_free(host: str, port: int) -> bool:
    for family, socktype, proto, _, address in socket.getaddrinfo(host, port, type=socket.SOCK_STREAM):
        with socket.socket(family, socktype, proto) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                sock.bind(address)
            except OSError:
                return False
    return True


class SettingsPayload(BaseModel):
    sample_no: str | None = Field(default=None, max_length=120)
    proposal_id: str | None = Field(default=None, max_length=120)
    operator: str | None = Field(default=None, max_length=120)


class ConfirmPayload(BaseModel):
    confirmed: bool = True
    operator: str | None = Field(default=None, max_length=120)


def read_pv(client: ReadOnlyPVClient):
    if not client:
        return None
    try:
        return client.get(timeout=2.0)
    except Exception:  # noqa: BLE001 - 单点失败不影响整页
        return None


class AppState:
    def __init__(self):
        self.db = AnisDB()
        self.recorder = AnisRecorder(self.db, connect_timeout=8.0)
        self.clients: dict[str, tuple[str, str, ReadOnlyPVClient]] = {}
        self.started_ms = now_ms()
        self._lock = threading.Lock()

    def connect_pvs(self) -> None:
        for key, label, pvname in PV_DEFS:
            self.clients[key] = (label, pvname, ReadOnlyPVClient(pvname))

    def start(self) -> bool:
        self.connect_pvs()
        return self.recorder.start()

    def stop(self) -> None:
        self.recorder.stop()

    def build_state(self) -> dict:
        snapshot = self.recorder.snapshot_state()
        raw = snapshot.get("values", {})
        values = {key: raw.get(pvname) for key, _, pvname in PV_DEFS}
        connected = snapshot.get("connected", {})
        healthy = sum(1 for _, _, pvname in PV_DEFS if connected.get(pvname))
        live = snapshot.get("run_no_live")
        elapsed = snapshot.get("elapsed_s", 0.0)
        return {
            "ok": True,
            "mode": "live",
            "pv_connected": healthy,
            "pv_total": len(PV_DEFS),
            "phase": snapshot.get("phase"),
            "server_ms": now_ms(),
            "started_ms": self.started_ms,
            "elapsed_s": elapsed,
            "timer_text": "%02d:%04.1f" % (int(elapsed // 60), elapsed % 60),
            "run_no": snapshot.get("run_no") or live,
            "run_no_live": live,
            "gongkuang": snapshot.get("gongkuang"),
            "fluence_total": snapshot.get("fluence_total"),
            "fluence_start": snapshot.get("fluence_start"),
            "fluence_delta": snapshot.get("fluence_delta"),
            "flux": snapshot.get("flux"),
            "fission": snapshot.get("fission"),
            "power_kw": snapshot.get("power_kw"),
            "proposal_id": snapshot.get("proposal_id") or values.get("proposal_id"),
            "exp_desc": snapshot.get("exp_desc") or values.get("exp_desc"),
            "beamsize": snapshot.get("beamsize") or values.get("beamsize"),
            "ctrl_stat": values.get("ctrl_stat"),
            "magnet": values.get("magnet"),
            "door": values.get("door"),
            "door_state": "OPEN" if snapshot.get("door") == 0 else "CLOSED",
            "shutter_on": values.get("shutter_on"),
            "shutter_off": values.get("shutter_off"),
            "shutter_open": bool(snapshot.get("t0_ms") is not None),
            "pending_run_id": snapshot.get("pending_run_id"),
            "pending_sample_no": snapshot.get("pending_sample_no"),
            "settings": self.db.get_settings(),
            "pv": [
                {
                    "key": key,
                    "label": label,
                    "pv": pvname,
                    "connected": connected.get(pvname, False),
                    "value": values.get(key),
                }
                for key, label, pvname in PV_DEFS
            ],
            "connected": snapshot.get("connected", {}),
            "recorder_started": self.recorder.started,
        }


STATE = AppState()


@asynccontextmanager
async def lifespan(app: FastAPI):
    connected = STATE.start()
    STATE.db.log_event(
        "Web服务启动",
        detail=json.dumps({"connected": connected, "port": PORT}, ensure_ascii=False),
    )
    try:
        yield
    finally:
        STATE.stop()
        STATE.db.log_event("Web服务停止")


app = FastAPI(title="ANIS BL11 By-Shutter Recorder", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://127.0.0.1:8011", "http://localhost:8011"],
    allow_methods=["GET", "POST"],
    allow_headers=["*"],
)


@app.get("/")
def index():
    if not os.path.isfile(INDEX_FILE):
        raise HTTPException(status_code=404, detail="index.html 不存在")
    return FileResponse(INDEX_FILE, media_type="text/html; charset=utf-8")


@app.get("/api/state")
def api_state():
    return STATE.build_state()


@app.get("/api/runs")
def api_runs(
    limit: int = Query(default=200, ge=1, le=2000),
    category: str | None = Query(default=None),
):
    return {"ok": True, "items": STATE.db.list_runs(limit=limit, category=category)}


@app.get("/api/logs")
def api_logs(
    limit: int = Query(default=200, ge=1, le=2000),
    category: str | None = Query(default=None),
):
    items = STATE.db.list_logs(limit=limit, category=category)
    for item in items:
        item["time_text"] = ms_to_text(item.get("ts_ms"))
    return {"ok": True, "items": items}


@app.post("/api/runs/{run_id}/confirm")
def api_confirm_run(run_id: int, payload: ConfirmPayload | None = None):
    body = payload or ConfirmPayload()
    run = STATE.db.get_run(run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="Run %d 不存在" % run_id)
    updated = STATE.db.confirm_run(run_id, body.confirmed, body.operator)
    STATE.db.log_event(
        "Run核签" if body.confirmed else "Run取消核签",
        pv=None,
        value=run_id,
        detail="operator=%s" % (body.operator or ""),
        run_id=run_id,
    )
    return {"ok": True, "run": updated}


@app.post("/api/sample/increment")
def api_sample_increment():
    sample_no, run_id = STATE.db.bump_pending_sample()
    STATE.db.log_event(
        "样品编号手动递增",
        value=sample_no,
        detail="pending_run_id=%s" % run_id,
        run_id=run_id,
    )
    return {"ok": True, "sample_no": sample_no, "run_id": run_id,
            "settings": STATE.db.get_settings()}


@app.post("/api/settings")
def api_settings(payload: SettingsPayload):
    updates = {key: value for key, value in payload.model_dump().items() if value not in (None, "")}
    if not updates:
        return {"ok": True, "settings": STATE.db.get_settings()}
    settings = STATE.db.update_settings(updates)
    STATE.db.log_event(
        "配置更新",
        detail=json.dumps(updates, ensure_ascii=False),
        value=json.dumps(updates, ensure_ascii=False),
    )
    return {"ok": True, "settings": settings}


@app.get("/api/export/csv")
def api_export_csv(category: str | None = Query(default=None)):
    os.makedirs(EXPORT_DIR, exist_ok=True)
    rows = STATE.db.list_runs(limit=100000, category=category)
    path = os.path.join(
        EXPORT_DIR, "anis_runs_%s.csv" % datetime.now().strftime("%Y%m%d_%H%M%S")
    )
    with open(path, "w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow([title for _, title in CSV_COLUMNS])
        for row in rows:
            values = []
            for key, _ in CSV_COLUMNS:
                value = row.get(key)
                if key.endswith("_ms"):
                    value = ms_to_text(value)
                elif key == "confirmed":
                    value = "是" if value else "否"
                values.append("" if value is None else value)
            writer.writerow(values)
    return FileResponse(
        path,
        media_type="text/csv; charset=utf-8",
        filename=os.path.basename(path),
    )


@app.get("/api/export/log")
def api_export_log(category: str | None = Query(default=None)):
    os.makedirs(EXPORT_DIR, exist_ok=True)
    rows = STATE.db.list_logs(limit=100000, category=category)
    path = os.path.join(
        EXPORT_DIR, "anis_audit_%s.log" % datetime.now().strftime("%Y%m%d_%H%M%S")
    )
    with open(path, "w", encoding="utf-8") as handle:
        for row in reversed(rows):
            handle.write(
                "%s | %-14s | run=%s | pv=%s | value=%s | %s\n"
                % (
                    ms_to_text(row.get("ts_ms")),
                    row.get("event") or "",
                    row.get("run_id"),
                    row.get("pv") or "",
                    row.get("value") or "",
                    row.get("detail") or "",
                )
            )
    return FileResponse(path, media_type="text/plain; charset=utf-8",
                        filename=os.path.basename(path))


@app.get("/api/health")
def api_health():
    return {
        "ok": True,
        "port": PORT,
        "recorder_started": STATE.recorder.started,
        "db": STATE.db.path,
    }


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="ANIS BL11 记录中枢服务")
    parser.add_argument("--host", default=HOST)
    parser.add_argument("--port", type=int, default=PORT)
    parser.add_argument("--check-only", action="store_true")
    args = parser.parse_args(argv)

    if args.port == 8000:
        print("端口 8000 已被智能中枢系统占用，本项目固定使用 8011", file=sys.stderr)
        return 2
    if not port_is_free(args.host, args.port):
        print("端口 %s:%d 已被占用，拒绝启动" % (args.host, args.port), file=sys.stderr)
        return 2
    print("端口检查通过: %s:%d 空闲" % (args.host, args.port))
    if args.check_only:
        return 0

    import uvicorn

    uvicorn.run(app, host=args.host, port=args.port, log_level="info")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
