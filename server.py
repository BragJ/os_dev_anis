"""ANIS BL11 By-Shutter 记录中枢 Web 服务。

固定监听 0.0.0.0:8011，启动前显式检查端口占用（绝不触碰 8000）。
所有 PV 访问经由 ReadOnlyPVClient，仅 get()/add_callback()。
所有本地写入只落在 /data/dev_anis/data/anis.db。
"""

from __future__ import annotations

import argparse
import csv
import io
import os
import re
import secrets
import socket
import sys
import threading
import time
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from urllib.parse import quote

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

import auth
from auth import (
    AuthError,
    create_access_token,
    decode_access_token,
    get_jwt_secret,
    hash_password,
    verify_password,
)
from db import AnisDB, beijing_now_text, now_ms
from epics_env import ReadOnlyPVClient
from proton_db import (
    ProtonDBConfigError,
    ProtonDBError,
    ProtonDBService,
    ProtonDBUnavailableError,
    load_dotenv,
)
from recorder import (
    PV_BEAMSIZE,
    PV_BEAMTIME,
    PV_CTRL_STAT,
    PV_DOOR,
    PV_EXP_DESC,
    PV_FLUX_A,
    PV_FLUX_B,
    PV_FLUX_C,
    PV_GONGKUANG,
    PV_MAGNET,
    PV_POWER,
    PV_PROPOSAL,
    PV_RUN_NO,
    PV_RUN_END,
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

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
INDEX_FILE = os.path.join(PROJECT_DIR, "index.html")
EXPORT_DIR = os.path.join(PROJECT_DIR, "data", "exports")
DAILY_ARCHIVE_DIR = os.path.join(PROJECT_DIR, "daily_archives")
DAILY_ARCHIVE_HOUR = 8
DAILY_ARCHIVE_BACKFILL_DAYS = 7
DAILY_ARCHIVE_FILENAME_CSV = "ANIS_台账_%s_08h-08h.csv"
DAILY_ARCHIVE_FILENAME_LOG = "ANIS_审计日志_%s_08h-08h.log"
DAILY_ARCHIVE_NAME_PATTERN = re.compile(
    r"^ANIS_(?:台账|审计日志)_\d{4}-\d{2}-\d{2}_08h-08h\.(?:csv|log)$"
)
_DAILY_ARCHIVE_LOCK = threading.Lock()
_DAILY_ARCHIVE_STOP = threading.Event()
_DAILY_ARCHIVE_THREAD: threading.Thread | None = None
HOST = "0.0.0.0"
PORT = 8011

PV_DEFS = [
    # 联锁与快门
    ("door", "屏蔽门", PV_DOOR),
    ("shutter_on", "中子开关开启脉冲", PV_SHUTTER_ON),
    ("shutter_off", "中子开关关闭脉冲", PV_SHUTTER_OFF),
    ("magnet", "磁铁电源状态 (BPS01)", PV_MAGNET),
    # 流控信息
    ("run_no", "流控 Run 号", PV_RUN_NO),
    ("ctrl_stat", "流控状态", PV_CTRL_STAT),
    ("proposal_id", "课题编号", PV_PROPOSAL),
    ("user_id", "用户 ID", PV_USER_ID),
    ("exp_desc", "实验描述", PV_EXP_DESC),
    ("beamsize", "束斑尺寸", PV_BEAMSIZE),
    # 流控时间
    ("soft_runstarttime", "流控开始时间", PV_RUN_START),
    ("soft_runendtime", "流控结束时间", PV_RUN_END),
    ("soft_runtime", "流控 runtime", PV_RUNTIME),
    ("soft_beamtime", "流控 beamtime", PV_BEAMTIME),
    # 综合工况与打靶
    ("gongkuang", "综合工况串", PV_GONGKUANG),
    ("power_kw", "打靶功率", PV_POWER),
    # 三路通量与注量
    ("flux_a", "A 路实时通量率", PV_FLUX_A),
    ("flux_b", "B 路实时通量率", PV_FLUX_B),
    ("flux_c", "C 路实时通量率", PV_FLUX_C),
    ("fluence_a", "A 路积分中子注量", PV_TOTAL_A),
    ("fluence_b", "B 路积分中子注量", PV_TOTAL_B),
    ("fluence_c", "C 路积分中子注量", PV_TOTAL_C),
]

CSV_COLUMNS = [
    ("id", "记录ID"),
    ("run_no", "Run号"),
    ("sample_no", "样品标识"),
    ("user_id", "User ID"),
    ("status", "状态"),
    ("classification", "分类"),
    ("proposal_id", "课题编号"),
    ("beamsize", "束斑尺寸"),
    ("code", "孔道编码"),
    ("channels", "孔道组合"),
    ("power_kw", "打靶功率kW"),
    ("soft_runstarttime", "流控开始时间"),
    ("soft_runendtime", "流控结束时间"),
    ("soft_runtime", "流控runtime"),
    ("soft_beamtime", "流控beamtime"),
    ("door_open_ms", "屏蔽门开启时间"),
    ("door_close_ms", "屏蔽门关闭时间"),
    ("t0_ms", "中子开关开启t0"),
    ("t1_ms", "中子开关关闭t1"),
    ("duration_s", "时长s"),
    ("fluence_a", "A路积分注量"),
    ("fluence_b", "B路积分注量"),
    ("fluence_c", "C路积分注量"),
    ("fluence_delta_a", "A路注量增量"),
    ("fluence_delta_b", "B路注量增量"),
    ("fluence_delta_c", "C路注量增量"),
]


BEIJING_TZ = timezone(timedelta(hours=8))
AUDIT_NOISE_EVENTS = {
    "Web服务启动", "Web服务停止", "系统启动", "系统停止",
    "日志清空", "审计日志清空", "配置更新", "断线告警", "断线重连恢复",
    "PV读取异常", "状态机异常", "会话恢复",
}
AUDIT_NOISE_MESSAGE_PATTERN = re.compile(
    r"Web\s*服务已(启动|停止)|记录中枢(启动|停止)|状态机(进入|退出)监听|"
    r"连接池心跳|健康检查|服务重启恢复(?:出束)?会话"
)


def ms_to_text(value) -> str:
    """统一按北京时间（UTC+8）格式化毫秒时间戳。"""
    if value in (None, ""):
        return ""
    try:
        stamp = datetime.fromtimestamp(int(value) / 1000.0, tz=BEIJING_TZ)
        return stamp.strftime("%Y-%m-%d %H:%M:%S")
    except (TypeError, ValueError, OSError):
        return str(value)


def is_audit_noise(row: dict) -> bool:
    event = str(row.get("event") or "").strip()
    message = str(row.get("message") or "").strip()
    return event in AUDIT_NOISE_EVENTS or bool(
        AUDIT_NOISE_MESSAGE_PATTERN.search(message)
    )


def filter_audit_logs(rows: list[dict]) -> list[dict]:
    return [row for row in rows if not is_audit_noise(row)]


def normalize_audit_message(message) -> str:
    """兼容历史日志旧文案，统一为当前展示与导出规范。"""
    text = str(message or "").strip()
    if not text:
        return ""
    # 快照锁定发生在 t0，注量必为 0，历史尾注不再展示。
    text = re.sub(
        r"^(Run #[^：:\n]*\s*快照锁定：.*?)，\s*(?:A/B/C\s*注量待\s*t1\s*冻结|"
        r"Total\s*/\s*≥1MeV\s*/\s*≥10MeV\s*注量待\s*t1\s*冻结)\s*$",
        r"\1",
        text,
    )
    # 屏蔽门日志历史上会追加“，实验描述 xxx”，展示时统一去掉。
    text = re.sub(
        r"^(屏蔽门(?:开启|关闭)[：:].*?)，\s*实验描述[^\n]*$",
        r"\1",
        text,
    )
    # 旧归档日志使用 A/B/C 内部代号，统一换成标准物理量表述。
    text = re.sub(
        r"A/B/C\s*冻结注量\s*([^，\n]+)",
        lambda match: "注量(Total / ≥1MeV / ≥10MeV)：%s (10^9 n/cm²)"
        % match.group(1).strip(),
        text,
    )
    text = re.sub(
        r"A/B/C\s*注量待\s*t1\s*冻结",
        "Total / ≥1MeV / ≥10MeV 注量待 t1 冻结",
        text,
    )
    # 归档日志统一使用“束流时长”，与当前 recorder 输出保持一致。
    text = re.sub(r"已归档：\s*时长\s*", "已归档：束流时长 ", text)
    # 归档状态统一为「Run结束」，兼容历史日志里的正式实验/调试/实验结束。
    text = re.sub(
        r"判定为「(?:实验结束|正式实验|调试/未启流控)」",
        "判定为「Run结束」",
        text,
    )
    # 归档结束文案去掉“判定为”，统一为“，Run结束”。
    text = re.sub(r"[，,]?\s*判定为「[^」\n]*」", "，Run结束", text)
    # 中子开关开启文案统一为“建立 Run 开始记录，锁定样品与工况快照”。
    text = text.replace("建立 Run 记录", "建立 Run 开始记录")
    text = re.sub(r"[，,]?\s*\d+(?:\.\d+)?\s*ms\s*后锁定样品与工况快照", "，锁定样品与工况快照", text)
    return text


def audit_log_text(row: dict) -> str:
    text = str(row.get("message") or row.get("event") or row.get("detail") or "--").strip()
    return normalize_audit_message(text) or "--"


def format_audit_log_line(row: dict) -> str:
    category = str(row.get("category") or "CONFIG").upper()
    text = audit_log_text(row)
    return "[%s] [%s] %s" % (
        ms_to_text(row.get("ts_ms")) or "--",
        category,
        text,
    )


def format_audit_note_line(row: dict) -> str | None:
    note = str(row.get("note") or "").strip()
    if not note:
        return None
    note_by = str(row.get("note_by") or "").strip() or "--"
    note_at = str(row.get("note_at") or "").strip() or "--"
    return "    ↳ [批注 | %s | %s] %s" % (note_by, note_at, note.replace("\n", " "))


def format_export_time_full(value) -> str:
    if value in (None, ""):
        return ""
    if isinstance(value, str):
        text = value.strip()
        if not text or text == "--":
            return ""
        match = re.match(
            r"^(\d{4})-(\d{2})-(\d{2})(?:[ T](\d{2}):(\d{2}):(\d{2}))?",
            text,
        )
        if match:
            year, month, day, hour, minute, second = match.groups()
            return "%s-%s-%s %s:%s:%s" % (
                year,
                month,
                day,
                hour or "00",
                minute or "00",
                second or "00",
            )
        if text.isdigit():
            value = int(text)
        else:
            return text
    return ms_to_text(value)


def parse_beijing_time_ms(value: str | None, *, end_of_day: bool = False) -> int | None:
    """把北京时间输入解析为毫秒时间戳；支持 datetime-local / ISO / 纯日期。"""
    if value is None:
        return None
    text = str(value).strip()
    if not text or text == "--":
        return None
    if text.isdigit():
        return int(text)
    candidate = text.replace("/", "-")
    match = re.match(
        r"^(\d{4})-(\d{2})-(\d{2})(?:[ T](\d{2}):(\d{2})(?::(\d{2}))?)?$",
        candidate,
    )
    if not match:
        match = re.match(
            r"^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2}):(\d{2})(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?$",
            candidate,
        )
    if not match:
        raise HTTPException(status_code=400, detail="时间格式无效：%s" % text)
    year, month, day, hour, minute, second = match.groups()
    try:
        if hour is None:
            stamp = datetime(
                int(year), int(month), int(day),
                23 if end_of_day else 0, 59 if end_of_day else 0, 59 if end_of_day else 0,
                tzinfo=BEIJING_TZ,
            )
        else:
            stamp = datetime(
                int(year), int(month), int(day),
                int(hour), int(minute), int(second or 0),
                tzinfo=BEIJING_TZ,
            )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="时间格式无效：%s" % text) from exc
    return int(stamp.timestamp() * 1000)


def format_range_label(start_ms: int | None, end_ms: int | None) -> str:
    def compact(value: int | None) -> str:
        if value is None:
            return "不限"
        return datetime.fromtimestamp(value / 1000.0, tz=BEIJING_TZ).strftime("%Y-%m-%d %H:%M:%S")
    if start_ms is None and end_ms is None:
        return "全部时间"
    return "%s ~ %s" % (compact(start_ms), compact(end_ms))


def export_filename_suffix(start_ms: int | None, end_ms: int | None) -> str:
    if start_ms is None and end_ms is None:
        return ""
    def part(value: int | None) -> str:
        if value is None:
            return "any"
        return datetime.fromtimestamp(value / 1000.0, tz=BEIJING_TZ).strftime("%Y%m%d%H%M%S")
    return "_" + part(start_ms) + "-" + part(end_ms)


def format_csv_row(row: dict) -> list:
    values = []
    for key, _ in CSV_COLUMNS:
        value = row.get(key)
        if key in ("door_open_ms", "door_close_ms"):
            value = format_export_time_full(value)
            if value == "":
                value = "--"
        elif key in ("t0_ms", "t1_ms"):
            value = format_export_time_full(value)
        elif key.endswith("_ms"):
            value = ms_to_text(value)
        elif key in ("status", "classification"):
            value = row.get("status") or row.get("classification")
        values.append("" if value is None else value)
    return values


def write_runs_csv(path: str, rows: list[dict]) -> None:
    with open(path, "w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow([title for _, title in CSV_COLUMNS])
        for row in rows:
            writer.writerow(format_csv_row(row))


def write_audit_log_file(
    path: str,
    rows: list[dict],
    *,
    generated_at: datetime,
    filter_label: str,
) -> None:
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(
            "# ANIS BL11 审计日志导出 | 北京时间 (UTC+8) | 生成于 %s | %s\n"
            % (generated_at.strftime("%Y-%m-%d %H:%M:%S"), filter_label)
        )
        handle.write("# 格式: [北京时间] [分类] 事件正文（与前端时间轴一致，最新置顶）\n")
        for row in rows:
            handle.write(format_audit_log_line(row) + "\n")
            note_line = format_audit_note_line(row)
            if note_line:
                handle.write(note_line + "\n")


def beijing_now() -> datetime:
    return datetime.now(BEIJING_TZ)


def latest_completed_run_date(now: datetime | None = None) -> date:
    """返回最近一个已经结束（越过次日 08:00）的运行日。"""
    moment = now or beijing_now()
    today = moment.date()
    cutoff = moment.replace(hour=DAILY_ARCHIVE_HOUR, minute=0, second=0, microsecond=0)
    if moment >= cutoff:
        return today - timedelta(days=1)
    return today - timedelta(days=2)


def run_day_window_ms(run_date: date) -> tuple[int, int, int]:
    """运行日区间 [当日 08:00, 次日 08:00)，返回起止毫秒与闭区间末尾毫秒。"""
    start_dt = datetime(
        run_date.year, run_date.month, run_date.day, DAILY_ARCHIVE_HOUR, 0, 0,
        tzinfo=BEIJING_TZ,
    )
    next_date = run_date + timedelta(days=1)
    end_dt = datetime(
        next_date.year, next_date.month, next_date.day, DAILY_ARCHIVE_HOUR, 0, 0,
        tzinfo=BEIJING_TZ,
    )
    start_ms = int(start_dt.timestamp() * 1000)
    end_excl_ms = int(end_dt.timestamp() * 1000)
    return start_ms, end_excl_ms, end_excl_ms - 1


def current_run_day_stats(now: datetime | None = None) -> dict:
    """统计当前运行日（北京时间 08:00 至今）的 Run 总数与已归档辐照时长。"""
    moment = now or beijing_now()
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=BEIJING_TZ)
    else:
        moment = moment.astimezone(BEIJING_TZ)
    run_date = moment.date() if moment.hour >= DAILY_ARCHIVE_HOUR else moment.date() - timedelta(days=1)
    start_ms, _end_excl_ms, _end_inclusive_ms = run_day_window_ms(run_date)
    end_ms = int(moment.timestamp() * 1000)
    summary = STATE.db.summarize_runs_for_period(start_ms, end_ms)
    return {
        "today_run_count": int(summary.get("total_runs") or 0),
        "today_duration_s": round(float(summary.get("total_duration_s") or 0.0), 3),
        "today_period_start_ms": start_ms,
        "today_period_end_ms": end_ms,
    }


def daily_archive_filenames(run_date: date) -> tuple[str, str]:
    label = run_date.isoformat()
    return (
        DAILY_ARCHIVE_FILENAME_CSV % label,
        DAILY_ARCHIVE_FILENAME_LOG % label,
    )


def daily_archive_period_label(run_date: date) -> str:
    next_date = run_date + timedelta(days=1)
    return "%s 08:00:00 ~ %s 08:00:00" % (
        run_date.isoformat(),
        next_date.isoformat(),
    )


def _count_csv_records(path: str) -> int:
    try:
        with open(path, "r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.reader(handle)
            rows = sum(1 for _ in reader)
        return max(rows - 1, 0)
    except OSError:
        return 0


def _count_log_records(path: str) -> int:
    try:
        with open(path, "r", encoding="utf-8") as handle:
            return sum(
                1 for line in handle
                if line.strip() and not line.lstrip().startswith("#")
            )
    except OSError:
        return 0


def generate_daily_archive(
    run_date: date,
    *,
    force: bool = False,
    now: datetime | None = None,
) -> dict:
    """生成指定运行日（08:00~次日08:00）的台账 CSV 与审计日志 .log。"""
    with _DAILY_ARCHIVE_LOCK:
        os.makedirs(DAILY_ARCHIVE_DIR, exist_ok=True)
        csv_name, log_name = daily_archive_filenames(run_date)
        csv_path = os.path.join(DAILY_ARCHIVE_DIR, csv_name)
        log_path = os.path.join(DAILY_ARCHIVE_DIR, log_name)
        if not force and os.path.isfile(csv_path) and os.path.isfile(log_path):
            return {
                "run_date": run_date.isoformat(),
                "status": "skipped",
                "reason": "already_exists",
                "csv_filename": csv_name,
                "log_filename": log_name,
            }

        start_ms, _end_excl_ms, end_inclusive_ms = run_day_window_ms(run_date)
        raw_logs = STATE.db.list_logs(
            limit=100000, start_ms=start_ms, end_ms=end_inclusive_ms
        )
        runs = STATE.db.list_runs(
            limit=100000, start_ms=start_ms, end_ms=end_inclusive_ms
        )
        if not runs and not raw_logs:
            return {
                "run_date": run_date.isoformat(),
                "status": "skipped",
                "reason": "no_data",
                "csv_filename": None,
                "log_filename": None,
            }

        logs = filter_audit_logs(raw_logs)
        generated_at = now or beijing_now()
        write_runs_csv(csv_path, runs)
        write_audit_log_file(
            log_path,
            logs,
            generated_at=generated_at,
            filter_label="运行日=%s | 时间范围(北京时间)=%s"
            % (run_date.isoformat(), daily_archive_period_label(run_date)),
        )
        return {
            "run_date": run_date.isoformat(),
            "status": "generated",
            "runs_count": len(runs),
            "logs_count": len(logs),
            "csv_filename": csv_name,
            "log_filename": log_name,
        }


def backfill_daily_archives(
    days: int = DAILY_ARCHIVE_BACKFILL_DAYS,
    *,
    force: bool = False,
    now: datetime | None = None,
) -> dict:
    """补齐最近 N 个已结束运行日中缺失的归档文件。"""
    days = max(1, min(int(days), 31))
    latest = latest_completed_run_date(now)
    results = []
    for offset in range(days):
        run_date = latest - timedelta(days=offset)
        try:
            results.append(generate_daily_archive(run_date, force=force, now=now))
        except Exception as exc:  # noqa: BLE001 - 单个日期失败不影响其余归档
            print("生成每日归档失败 %s：%s" % (run_date, exc), file=sys.stderr)
            results.append(
                {
                    "run_date": run_date.isoformat(),
                    "status": "error",
                    "error": str(exc),
                }
            )
    generated = [r for r in results if r.get("status") == "generated"]
    return {
        "ok": True,
        "days": days,
        "generated": len(generated),
        "generated_items": generated,
        "items": results,
    }


def list_daily_archives() -> dict:
    os.makedirs(DAILY_ARCHIVE_DIR, exist_ok=True)
    by_date: dict[str, dict] = {}
    for name in os.listdir(DAILY_ARCHIVE_DIR):
        if not DAILY_ARCHIVE_NAME_PATTERN.match(name):
            continue
        path = os.path.join(DAILY_ARCHIVE_DIR, name)
        if not os.path.isfile(path):
            continue
        match = re.match(
            r"^ANIS_(?:台账|审计日志)_(\d{4}-\d{2}-\d{2})_08h-08h\.(csv|log)$",
            name,
        )
        if not match:
            continue
        run_label, kind = match.groups()
        try:
            run_date = date.fromisoformat(run_label)
        except ValueError:
            continue
        entry = by_date.setdefault(
            run_label,
            {
                "run_date": run_label,
                "period_label": daily_archive_period_label(run_date),
                "period_note": "%s 08:00 ~ 次日 08:00" % run_label,
                "runs_count": 0,
                "shutter_open_count": 0,
                "logs_count": 0,
                "csv_filename": None,
                "log_filename": None,
                "csv_size": 0,
                "log_size": 0,
                "csv_download_url": None,
                "log_download_url": None,
            },
        )
        size = os.path.getsize(path)
        if kind == "csv":
            entry["csv_filename"] = name
            entry["csv_size"] = size
            entry["runs_count"] = _count_csv_records(path)
            entry["csv_download_url"] = "/api/daily-archives/download?filename=" + quote(name)
        else:
            entry["log_filename"] = name
            entry["log_size"] = size
            entry["logs_count"] = _count_log_records(path)
            entry["log_download_url"] = "/api/daily-archives/download?filename=" + quote(name)
    items = sorted(by_date.values(), key=lambda item: item["run_date"], reverse=True)
    if items:
        ranges = []
        for item in items:
            start_ms, _end_excl_ms, end_inclusive_ms = run_day_window_ms(
                date.fromisoformat(item["run_date"])
            )
            ranges.append((start_ms, end_inclusive_ms))
        try:
            shutter_counts = STATE.db.count_shutter_opens_in_ranges(ranges)
        except Exception as exc:  # noqa: BLE001 - 统计失败不影响归档列表展示
            print("统计每日开 Shutter 次数失败：%s" % exc, file=sys.stderr)
            shutter_counts = [0] * len(items)
        for item, count in zip(items, shutter_counts):
            item["shutter_open_count"] = int(count)
    return {"ok": True, "count": len(items), "items": items}


def seconds_until_next_daily_archive(now: datetime | None = None) -> float:
    moment = now or beijing_now()
    target = moment.replace(
        hour=DAILY_ARCHIVE_HOUR, minute=0, second=5, microsecond=0
    )
    if moment >= target:
        target += timedelta(days=1)
    return max(0.0, (target - moment).total_seconds())


def _daily_archive_loop(stop_event: threading.Event) -> None:
    while not stop_event.is_set():
        wait_seconds = seconds_until_next_daily_archive()
        if stop_event.wait(wait_seconds):
            break
        now = beijing_now()
        run_date = latest_completed_run_date(now)
        try:
            result = generate_daily_archive(run_date, force=True, now=now)
            print(
                "[daily-archive] %s 自动归档 %s：%s"
                % (now.strftime("%Y-%m-%d %H:%M:%S"), run_date.isoformat(), result.get("status")),
                flush=True,
            )
        except Exception as exc:  # noqa: BLE001 - 定时归档失败不能中断服务
            print(
                "[daily-archive] 自动归档失败 %s：%s" % (run_date, exc),
                file=sys.stderr,
                flush=True,
            )


def start_daily_archive_scheduler() -> None:
    global _DAILY_ARCHIVE_THREAD
    if _DAILY_ARCHIVE_THREAD is not None and _DAILY_ARCHIVE_THREAD.is_alive():
        return
    _DAILY_ARCHIVE_STOP.clear()
    _DAILY_ARCHIVE_THREAD = threading.Thread(
        target=_daily_archive_loop,
        args=(_DAILY_ARCHIVE_STOP,),
        name="daily-archive-scheduler",
        daemon=True,
    )
    _DAILY_ARCHIVE_THREAD.start()


def stop_daily_archive_scheduler() -> None:
    _DAILY_ARCHIVE_STOP.set()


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
    # 样品标识/课题编号等均为只读 PV，仅双角色值班人员允许本地记录。
    operator: str | None = Field(default=None, max_length=500)
    leaders: list[str] | None = Field(default=None, max_length=50)
    participants: list[str] | None = Field(default=None, max_length=50)


class ConfirmPayload(BaseModel):
    confirmed: bool = True
    operator: str | None = Field(default=None, max_length=500)


class AuditLogNotePayload(BaseModel):
    note: str | None = Field(default="", max_length=2000)


class BeamTimeItemPayload(BaseModel):
    index: int | None = None
    label: str | None = Field(default=None, max_length=200)
    start: str | None = Field(default=None, max_length=64)
    end: str | None = Field(default=None, max_length=64)


class BeamTimeBatchPayload(BaseModel):
    items: list[BeamTimeItemPayload] = Field(default_factory=list, max_length=500)


class RegisterPayload(BaseModel):
    username: str = Field(min_length=2, max_length=64)
    real_name: str = Field(min_length=1, max_length=64)
    password: str = Field(min_length=8, max_length=128)
    dept: str = Field(default="", max_length=128)
    request_operator: bool = False


class LoginPayload(BaseModel):
    username: str = Field(min_length=1, max_length=64)
    password: str = Field(min_length=1, max_length=128)


class AdminUserUpdatePayload(BaseModel):
    role: str | None = None
    status: str | None = None
    approve_upgrade: bool = False


class ChangePasswordPayload(BaseModel):
    old_password: str = Field(min_length=1, max_length=128)
    new_password: str = Field(min_length=6, max_length=128)


class ResetPasswordPayload(BaseModel):
    new_password: str = Field(min_length=6, max_length=128)


BEAMTIME = ProtonDBService()


def beamtime_error_response(exc: ProtonDBError) -> JSONResponse:
    status_code = getattr(exc, "status_code", 500)
    if isinstance(exc, (ProtonDBConfigError, ProtonDBUnavailableError)):
        status_code = 503
    return JSONResponse(
        status_code=status_code,
        content={"ok": False, "error": str(exc), "status": "数据库不可用" if status_code >= 500 else "参数错误"},
    )


def beam_seconds_of(value) -> int:
    """SUM 口径为秒：四舍五入取整。"""
    try:
        return int(round(float(value or 0)))
    except (TypeError, ValueError):
        return 0


def beam_hours_of(seconds) -> float:
    return round(int(seconds) / 3600.0, 2)


def remember_beam_time(mode: str, label, start_utc: str, end_utc: str, value) -> None:
    """把一次成功核算写入本地 SQLite 历史表；失败不影响接口返回。"""
    seconds = beam_seconds_of(value)
    try:
        STATE.db.add_beam_time_history(
            mode=mode,
            label=label,
            start_utc=start_utc,
            end_utc=end_utc,
            beam_seconds=seconds,
            beam_hours=beam_hours_of(seconds),
        )
    except Exception as exc:  # noqa: BLE001 - 历史落库失败不应影响核算结果
        print("记录束流时间历史失败：%s" % exc, file=sys.stderr)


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
            "t0_ms": snapshot.get("t0_ms"),
            "timer_text": "%02d:%04.1f" % (int(elapsed // 60), elapsed % 60),
            "run_no": snapshot.get("run_no") or live,
            "run_no_live": live,
            "gongkuang": snapshot.get("gongkuang"),
            "flux_a": snapshot.get("flux_a"),
            "flux_b": snapshot.get("flux_b"),
            "flux_c": snapshot.get("flux_c"),
            "fluence_a": snapshot.get("fluence_a"),
            "fluence_b": snapshot.get("fluence_b"),
            "fluence_c": snapshot.get("fluence_c"),
            "fluence_start_a": snapshot.get("fluence_start_a"),
            "fluence_start_b": snapshot.get("fluence_start_b"),
            "fluence_start_c": snapshot.get("fluence_start_c"),
            "fluence_delta_a": snapshot.get("fluence_delta_a"),
            "fluence_delta_b": snapshot.get("fluence_delta_b"),
            "fluence_delta_c": snapshot.get("fluence_delta_c"),
            "power_kw": snapshot.get("power_kw"),
            "proposal_id": snapshot.get("proposal_id") or values.get("proposal_id"),
            "user_id": snapshot.get("user_id") or values.get("user_id"),
            "exp_desc": snapshot.get("exp_desc"),
            "sample_no": snapshot.get("exp_desc"),
            "beamsize": snapshot.get("beamsize") or values.get("beamsize"),
            "soft_runstarttime": snapshot.get("soft_runstarttime") or values.get("soft_runstarttime"),
            "soft_runendtime": snapshot.get("soft_runendtime") or values.get("soft_runendtime"),
            "soft_runtime": snapshot.get("soft_runtime") if snapshot.get("soft_runtime") is not None else values.get("soft_runtime"),
            "soft_beamtime": snapshot.get("soft_beamtime") if snapshot.get("soft_beamtime") is not None else values.get("soft_beamtime"),
            "ctrl_stat": values.get("ctrl_stat"),
            "magnet": values.get("magnet"),
            "door": values.get("door"),
            "door_state": "OPEN" if snapshot.get("door") == 0 else "CLOSED",
            "shutter_on": values.get("shutter_on"),
            "shutter_off": values.get("shutter_off"),
            "shtr_on": snapshot.get("shtr_on", 0),
            "shtr_off": snapshot.get("shtr_off", 0),
            "shutter_open": snapshot.get("shutter_open", False),
            "shutter_text": snapshot.get("shutter_text"),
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


def _configured_admin_password() -> str:
    password = (os.getenv("ANIS_ADMIN_PASS") or "").strip()
    if password:
        return password
    # 首次部署且用户未配置时生成随机密码，避免使用固定弱口令。
    generated = secrets.token_urlsafe(18)
    with open(auth.DOTENV_FILE, "a", encoding="utf-8") as handle:
        handle.write("\nANIS_ADMIN_PASS=%s\n" % generated)
    os.environ["ANIS_ADMIN_PASS"] = generated
    return generated


def seed_initial_admin() -> None:
    """仅当数据库中没有管理员时初始化 .env 指定的管理员账号。"""
    if STATE.db.has_admin():
        return
    auth.load_env_file()
    username = (os.getenv("ANIS_ADMIN_USER") or "admin").strip() or "admin"
    password = _configured_admin_password()
    STATE.db.ensure_initial_admin(username=username, password=password)


def _bearer_token(request: Request) -> str | None:
    header = request.headers.get("Authorization") or ""
    if not header.lower().startswith("bearer "):
        return None
    return header[7:].strip() or None


def current_user_optional(request: Request) -> dict | None:
    token = _bearer_token(request)
    if not token:
        return None
    try:
        payload = decode_access_token(token, get_jwt_secret())
        user_id = int(payload.get("sub"))
    except (AuthError, TypeError, ValueError):
        return None
    user = STATE.db.get_user(user_id)
    if user is None or user.get("status") != "active":
        return None
    return {
        "id": int(user["id"]),
        "username": str(user["username"]),
        "real_name": str(user["real_name"]),
        "dept": str(user.get("dept") or ""),
        "role": str(user["role"]),
        "status": str(user["status"]),
        "upgrade_requested": int(user.get("upgrade_requested") or 0),
    }


def current_user_required(user: dict | None = Depends(current_user_optional)) -> dict:
    if user is None:
        raise HTTPException(status_code=401, detail="请先登录")
    return user


def require_operator(user: dict = Depends(current_user_required)) -> dict:
    if user.get("role") not in ("operator", "admin"):
        raise HTTPException(status_code=403, detail="需要值班员或管理员权限")
    return user


def require_admin(user: dict = Depends(current_user_required)) -> dict:
    if user.get("role") != "admin":
        raise HTTPException(status_code=403, detail="需要管理员权限")
    return user


@asynccontextmanager
async def lifespan(app: FastAPI):
    auth.load_env_file()
    load_dotenv()
    seed_initial_admin()
    STATE.start()
    try:
        backfill_result = backfill_daily_archives(DAILY_ARCHIVE_BACKFILL_DAYS)
        print(
            "[daily-archive] 启动补齐完成：检查 %d 天，新生成 %d 天"
            % (backfill_result.get("days", 0), backfill_result.get("generated", 0)),
            flush=True,
        )
    except Exception as exc:  # noqa: BLE001 - 归档补齐失败不应阻止服务启动
        print("[daily-archive] 启动补齐失败：%s" % exc, file=sys.stderr, flush=True)
    start_daily_archive_scheduler()
    try:
        yield
    finally:
        stop_daily_archive_scheduler()
        STATE.stop()


app = FastAPI(title="ANIS BL11 By-Shutter Recorder", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://127.0.0.1:8011", "http://localhost:8011"],
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["*"],
)

STATIC_DIR = os.path.join(PROJECT_DIR, "static")
os.makedirs(STATIC_DIR, exist_ok=True)
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.get("/")
def index():
    if not os.path.isfile(INDEX_FILE):
        raise HTTPException(status_code=404, detail="index.html 不存在")
    return FileResponse(INDEX_FILE, media_type="text/html; charset=utf-8")


@app.get("/api/state")
def api_state(user: dict = Depends(current_user_required)):
    return STATE.build_state()


@app.post("/api/auth/register")
def api_register(payload: RegisterPayload):
    username = payload.username.strip()
    real_name = payload.real_name.strip()
    dept = payload.dept.strip()
    if not username or not real_name:
        raise HTTPException(status_code=400, detail="账号和真实姓名不能为空")
    if STATE.db.get_user_by_username(username) is not None:
        raise HTTPException(status_code=409, detail="该登录账号已存在")
    try:
        user = STATE.db.create_user(
            username=username,
            real_name=real_name,
            password_hash=hash_password(payload.password),
            dept=dept,
            role="viewer",
            upgrade_requested=1 if payload.request_operator else 0,
            status="active",
        )
    except Exception as exc:  # noqa: BLE001 - 唯一约束等注册错误统一返回 409
        if "UNIQUE" in str(exc).upper():
            raise HTTPException(status_code=409, detail="该登录账号已存在") from exc
        raise
    return {"ok": True, "user": user}


@app.post("/api/auth/login")
def api_login(payload: LoginPayload):
    user = STATE.db.get_user_by_username(payload.username.strip())
    if user is None or not verify_password(payload.password, user.get("password_hash")):
        raise HTTPException(status_code=401, detail="账号或密码错误")
    if user.get("status") != "active":
        raise HTTPException(status_code=403, detail="账号已被禁用")
    STATE.db.mark_user_login(int(user["id"]))
    token = create_access_token(
        int(user["id"]), str(user["username"]), str(user["role"]), get_jwt_secret()
    )
    return {
        "ok": True,
        "token": token,
        "user": {
            "id": int(user["id"]),
            "username": str(user["username"]),
            "real_name": str(user["real_name"]),
            "role": str(user["role"]),
            "upgrade_requested": int(user.get("upgrade_requested") or 0),
        },
    }


@app.get("/api/auth/me")
def api_auth_me(user: dict = Depends(current_user_required)):
    return {"ok": True, "user": user}


@app.post("/api/auth/change-password")
def api_change_password(
    payload: ChangePasswordPayload,
    user: dict = Depends(current_user_required),
):
    stored = STATE.db.get_user(int(user["id"]))
    if stored is None:
        raise HTTPException(status_code=400, detail="当前用户不存在")
    if not verify_password(payload.old_password, stored.get("password_hash")):
        raise HTTPException(status_code=400, detail="原密码错误")
    STATE.db.change_user_password(int(user["id"]), hash_password(payload.new_password))
    STATE.db.log_event("个人密码修改", detail="user=%s" % user["username"])
    return {"ok": True}


@app.get("/api/admin/users")
def api_admin_users(user: dict = Depends(require_admin)):
    return {"ok": True, "items": STATE.db.list_users()}


@app.post("/api/admin/users/{user_id}/role")
def api_admin_update_user(
    user_id: int,
    payload: AdminUserUpdatePayload,
    user: dict = Depends(require_admin),
):
    if payload.role is not None and payload.role not in ("admin", "operator", "viewer"):
        raise HTTPException(status_code=400, detail="角色必须是 admin / operator / viewer")
    if payload.status is not None and payload.status not in ("active", "disabled"):
        raise HTTPException(status_code=400, detail="账号状态必须是 active / disabled")
    try:
        updated = STATE.db.update_user_admin(
            target_user_id=user_id,
            actor_user_id=int(user["id"]),
            role=payload.role,
            status=payload.status,
            approve_upgrade=payload.approve_upgrade,
        )
    except KeyError as exc:
        raise HTTPException(status_code=404, detail="目标用户不存在") from exc
    except PermissionError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    STATE.db.log_event(
        "用户权限调整",
        detail="admin=%s target=%s role=%s status=%s upgrade=%s"
        % (user["username"], user_id, payload.role, payload.status, payload.approve_upgrade),
    )
    return {"ok": True, "user": updated}


@app.post("/api/admin/users/{user_id}/reset-password")
def api_admin_reset_password(
    user_id: int,
    payload: ResetPasswordPayload,
    user: dict = Depends(require_admin),
):
    target = STATE.db.get_user(user_id)
    if target is None:
        raise HTTPException(status_code=404, detail="目标用户不存在")
    try:
        STATE.db.change_user_password(user_id, hash_password(payload.new_password))
    except KeyError as exc:
        raise HTTPException(status_code=404, detail="目标用户不存在") from exc
    STATE.db.log_event(
        "管理员重置密码",
        detail="admin=%s target=%s" % (user["username"], target["username"]),
    )
    return {"ok": True}


@app.delete("/api/admin/users/{user_id}")
def api_admin_delete_user(user_id: int, user: dict = Depends(require_admin)):
    try:
        STATE.db.delete_user(user_id, int(user["id"]))
    except KeyError as exc:
        raise HTTPException(status_code=404, detail="目标用户不存在") from exc
    except PermissionError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    STATE.db.log_event(
        "管理员删除用户",
        detail="admin=%s target_id=%s" % (user["username"], user_id),
    )
    return {"ok": True}


@app.get("/api/runs")
def api_runs(
    limit: int | None = Query(default=None, ge=1, le=2000),
    category: str | None = Query(default=None),
    keyword: str | None = Query(default=None, max_length=200),
    page: int = Query(default=1, ge=1),
    page_size: int | None = Query(default=None, ge=10, le=200),
    user: dict = Depends(current_user_required),
):
    if page_size is None and limit is not None:
        items = STATE.db.list_runs(
            limit=limit, category=category, keyword=keyword
        )
        filtered_total = STATE.db.count_runs(category=category, keyword=keyword)
        all_total = STATE.db.count_runs()
        today_stats = current_run_day_stats()
        return {
            "ok": True,
            "items": items,
            "total": filtered_total,
            "page": 1,
            "page_size": limit,
            "total_pages": max(1, (filtered_total + limit - 1) // limit),
            "all_total": all_total,
            **today_stats,
        }
    result = STATE.db.list_runs_paged(
        page=page,
        page_size=page_size or 20,
        category=category,
        keyword=keyword,
    )
    today_stats = current_run_day_stats()
    return {"ok": True, **result, **today_stats}


@app.get("/api/logs")
def api_logs(
    limit: int = Query(default=200, ge=1, le=2000),
    category: str | None = Query(default=None),
    user: dict = Depends(current_user_required),
):
    items = filter_audit_logs(STATE.db.list_logs(limit=limit, category=category))
    for item in items:
        item["time_text"] = ms_to_text(item.get("ts_ms"))
        item["message"] = audit_log_text(item)
        item["note"] = item.get("note")
        item["note_by"] = item.get("note_by")
        item["note_at"] = item.get("note_at")
    return {"ok": True, "items": items}


@app.post("/api/logs/{log_id}/note")
def api_update_log_note(
    log_id: int,
    payload: AuditLogNotePayload,
    user: dict = Depends(current_user_required),
):
    note = (payload.note or "").strip()
    updated = STATE.db.update_audit_log_note(
        log_id,
        note,
        note_by=user.get("username") if note else None,
        note_at=beijing_now_text() if note else None,
    )
    if updated is None:
        raise HTTPException(status_code=404, detail="日志记录不存在")
    updated["time_text"] = ms_to_text(updated.get("ts_ms"))
    updated["message"] = audit_log_text(updated)
    updated["note"] = updated.get("note")
    updated["note_by"] = updated.get("note_by")
    updated["note_at"] = updated.get("note_at")
    return {"ok": True, "item": updated}


@app.post("/api/runs/{run_id}/confirm")
def api_confirm_run(
    run_id: int,
    payload: ConfirmPayload | None = None,
    user: dict = Depends(require_operator),
):
    body = payload or ConfirmPayload()
    run = STATE.db.get_run(run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="Run %d 不存在" % run_id)
    if bool(run.get("confirmed")) and user.get("role") != "admin":
        raise HTTPException(status_code=403, detail="已核签 Run 仅管理员可修订")
    # 核签人固定取已认证身份，不能由请求体伪造。
    operator = user["username"]
    updated = STATE.db.confirm_run(run_id, body.confirmed, operator)
    STATE.db.log_event(
        "Run核签" if body.confirmed else "Run取消核签",
        pv=None,
        value=run_id,
        detail="operator=%s" % operator,
        run_id=run_id,
    )
    return {"ok": True, "run": updated}


@app.post("/api/settings")
def api_settings(payload: SettingsPayload, user: dict = Depends(require_operator)):
    updates = {key: value for key, value in payload.model_dump().items() if value not in (None, "")}
    allowed = {"operator", "leaders", "participants"}
    updates = {key: value for key, value in updates.items() if key in allowed}
    if not updates:
        return {"ok": True, "settings": STATE.db.get_settings()}
    settings = STATE.db.update_settings(updates)
    return {"ok": True, "settings": settings}


@app.get("/api/beam-time")
def api_beam_time(
    start: str | None = Query(default=None, max_length=64),
    end: str | None = Query(default=None, max_length=64),
    label: str | None = Query(default=None, max_length=200),
    user: dict = Depends(current_user_required),
):
    try:
        result = BEAMTIME.query_range(start, end)
    except ProtonDBError as exc:
        return beamtime_error_response(exc)
    seconds = beam_seconds_of(result["total_proton_num"])
    remember_beam_time("单段查询", label, result["start_utc"], result["end_utc"], result["total_proton_num"])
    return {
        "ok": True,
        "start_utc": result["start_utc"],
        "end_utc": result["end_utc"],
        "sample_count": result["sample_count"],
        "total_proton_num": seconds,
        "beam_seconds": seconds,
        "beam_hours": beam_hours_of(seconds),
        "label": (label or "").strip() or "--",
    }


@app.post("/api/beam-time/batch")
def api_beam_time_batch(
    payload: BeamTimeBatchPayload,
    user: dict = Depends(current_user_required),
):
    batch_items = [
        {**item.model_dump(), "label": (item.label or "").strip() or "--"}
        for item in payload.items
    ]
    try:
        result = BEAMTIME.query_batch(batch_items)
    except ProtonDBError as exc:
        return beamtime_error_response(exc)
    items: list[dict] = []
    total_seconds = 0
    for item in result["items"]:
        entry = dict(item)
        if entry.get("status") == "已完成":
            seconds = beam_seconds_of(entry.get("total_proton_num"))
            total_seconds += seconds
            entry["total_proton_num"] = seconds
            entry["beam_seconds"] = seconds
            entry["beam_hours"] = beam_hours_of(seconds)
            remember_beam_time(
                "批量导入", entry.get("label"), entry.get("start_utc"), entry.get("end_utc"), seconds
            )
        items.append(entry)
    return {
        "ok": True,
        "items": items,
        "total_sum": total_seconds,
        "total_seconds": total_seconds,
        "total_hours": beam_hours_of(total_seconds),
    }


@app.get("/api/beam-time/history")
def api_beam_time_history(
    limit: int = Query(default=200, ge=1, le=5000),
    user: dict = Depends(current_user_required),
):
    return {"ok": True, "items": STATE.db.list_beam_time_history(limit=limit)}


@app.get("/api/beam-time/history/export")
def api_beam_time_history_export(
    limit: int = Query(default=5000, ge=1, le=5000),
    user: dict = Depends(current_user_required),
):
    os.makedirs(EXPORT_DIR, exist_ok=True)
    rows = STATE.db.list_beam_time_history(limit=limit)
    path = os.path.join(
        EXPORT_DIR, "anis_beam_time_history_%s.csv" % beijing_now().strftime("%Y%m%d_%H%M%S")
    )
    with open(path, "w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(
            [
                "序号",
                "查阅时间",
                "核算方式",
                "课题/用户备注",
                "开始时间(UTC)",
                "结束时间(UTC)",
                "有效束流时间(s)",
                "折算小时(h)",
            ]
        )
        for row in rows:
            writer.writerow(
                [
                    row.get("id"),
                    row.get("created_at"),
                    row.get("mode"),
                    row.get("label") or "--",
                    row.get("start_utc"),
                    row.get("end_utc"),
                    int(row.get("beam_seconds") or 0),
                    "%.2f" % float(row.get("beam_hours") or 0.0),
                ]
            )
    return FileResponse(
        path,
        media_type="text/csv; charset=utf-8",
        filename=os.path.basename(path),
    )


@app.get("/api/export/csv")
def api_export_csv(
    category: str | None = Query(default=None),
    start_time: str | None = Query(default=None),
    end_time: str | None = Query(default=None),
    user: dict = Depends(current_user_required),
):
    os.makedirs(EXPORT_DIR, exist_ok=True)
    start_ms = parse_beijing_time_ms(start_time)
    end_ms = parse_beijing_time_ms(end_time, end_of_day=True)
    if start_ms is not None and end_ms is not None and start_ms > end_ms:
        raise HTTPException(status_code=400, detail="开始时间不能晚于结束时间")
    rows = STATE.db.list_runs(
        limit=100000, category=category, start_ms=start_ms, end_ms=end_ms
    )
    now_bj = datetime.now(BEIJING_TZ)
    path = os.path.join(
        EXPORT_DIR,
        "anis_runs_%s%s.csv" % (
            now_bj.strftime("%Y%m%d_%H%M%S"),
            export_filename_suffix(start_ms, end_ms),
        ),
    )
    write_runs_csv(path, rows)
    return FileResponse(
        path,
        media_type="text/csv; charset=utf-8",
        filename=os.path.basename(path),
    )


@app.get("/api/export/log")
def api_export_log(
    category: str | None = Query(default=None),
    start_time: str | None = Query(default=None),
    end_time: str | None = Query(default=None),
    user: dict = Depends(current_user_required),
):
    os.makedirs(EXPORT_DIR, exist_ok=True)
    start_ms = parse_beijing_time_ms(start_time)
    end_ms = parse_beijing_time_ms(end_time, end_of_day=True)
    if start_ms is not None and end_ms is not None and start_ms > end_ms:
        raise HTTPException(status_code=400, detail="开始时间不能晚于结束时间")
    rows = filter_audit_logs(
        STATE.db.list_logs(
            limit=100000, category=category, start_ms=start_ms, end_ms=end_ms
        )
    )
    now_bj = datetime.now(BEIJING_TZ)
    path = os.path.join(
        EXPORT_DIR,
        "anis_audit_%s%s.log" % (
            now_bj.strftime("%Y%m%d_%H%M%S"),
            export_filename_suffix(start_ms, end_ms),
        ),
    )
    filter_parts = [
        ("分类=" + category.strip().upper()) if category and category.strip() else "全部有效实验事件",
        "时间范围(北京时间)=" + format_range_label(start_ms, end_ms),
    ]
    filter_label = " | ".join(filter_parts)
    write_audit_log_file(path, rows, generated_at=now_bj, filter_label=filter_label)
    return FileResponse(path, media_type="text/plain; charset=utf-8",
                        filename=os.path.basename(path))


@app.get("/api/daily-archives")
def api_daily_archives(user: dict = Depends(current_user_required)):
    return list_daily_archives()


@app.post("/api/daily-archives/refresh")
def api_daily_archives_refresh(
    days: int = Query(default=DAILY_ARCHIVE_BACKFILL_DAYS, ge=1, le=31),
    force: bool = Query(default=False),
    user: dict = Depends(current_user_required),
):
    return backfill_daily_archives(days=days, force=force)


@app.get("/api/daily-archives/download")
def api_daily_archives_download(
    filename: str = Query(..., max_length=255),
    user: dict = Depends(current_user_required),
):
    if not filename or not DAILY_ARCHIVE_NAME_PATTERN.match(filename):
        raise HTTPException(status_code=400, detail="非法归档文件名")
    if os.path.basename(filename) != filename:
        raise HTTPException(status_code=400, detail="非法归档文件名")
    path = os.path.abspath(os.path.join(DAILY_ARCHIVE_DIR, filename))
    root = os.path.abspath(DAILY_ARCHIVE_DIR)
    if os.path.commonpath([root, path]) != root:
        raise HTTPException(status_code=400, detail="非法归档文件路径")
    if not os.path.isfile(path):
        raise HTTPException(status_code=404, detail="归档文件不存在")
    media_type = (
        "text/csv; charset=utf-8"
        if filename.lower().endswith(".csv")
        else "text/plain; charset=utf-8"
    )
    return FileResponse(path, media_type=media_type, filename=filename)


@app.get("/api/health")
def api_health(user: dict = Depends(current_user_required)):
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
