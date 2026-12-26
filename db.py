"""ANIS SQLite 数据模型。

默认且唯一的业务数据库路径为 /data/dev_anis/data/anis.db。
所有写入都只发生在这个文件（测试可使用临时路径）。
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
import threading
import time
from datetime import datetime, timedelta, timezone

from auth import ROLES, STATUSES, hash_password

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_DB_PATH = os.path.join(PROJECT_DIR, "data", "anis.db")
DEFAULT_SAMPLE_NO = "B04"
BEIJING_TZ = timezone(timedelta(hours=8))

STATUS_SWAPPING = "换样中"
STATUS_WAITING = "待出束"
STATUS_BEAM_ON = "出束中"
STATUS_RUN_END = "Run结束"
STATUS_FORMAL = "正式实验"
STATUS_DEBUG = "调试/未启流控"

_SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    sample_no TEXT,
    run_no REAL,
    status TEXT NOT NULL,
    confirmed INTEGER NOT NULL DEFAULT 0,
    confirmed_ms INTEGER,
    confirmed_by TEXT,
    proposal_id TEXT,
    exp_desc TEXT,
    beamsize TEXT,
    gongkuang_raw TEXT,
    code TEXT,
    channels TEXT,
    fc TEXT,
    tf TEXT,
    magnet TEXT,
    power_kw REAL,
    user_id TEXT,
    soft_runstarttime TEXT,
    soft_runendtime TEXT,
    soft_runtime REAL,
    soft_beamtime REAL,
    door_open_ms INTEGER,
    door_close_ms INTEGER,
    t0_ms INTEGER,
    t1_ms INTEGER,
    duration_s REAL,
    fluence_a REAL,
    fluence_b REAL,
    fluence_c REAL,
    fluence_delta_a REAL,
    fluence_delta_b REAL,
    fluence_delta_c REAL,
    classification TEXT,
    created_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_runs_status ON runs(status);
CREATE INDEX IF NOT EXISTS idx_runs_t0 ON runs(t0_ms);

CREATE TABLE IF NOT EXISTS audit_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_ms INTEGER NOT NULL,
    event TEXT NOT NULL,
    category TEXT,
    message TEXT,
    pv TEXT,
    value TEXT,
    detail TEXT,
    run_id INTEGER,
    note TEXT,
    note_by TEXT,
    note_at TEXT,
    FOREIGN KEY(run_id) REFERENCES runs(id)
);

CREATE INDEX IF NOT EXISTS idx_audit_ts ON audit_logs(ts_ms);
CREATE INDEX IF NOT EXISTS idx_audit_event ON audit_logs(event);

CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS beam_time_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at TEXT NOT NULL,
    mode TEXT NOT NULL,
    label TEXT NOT NULL DEFAULT '--',
    start_utc TEXT NOT NULL,
    end_utc TEXT NOT NULL,
    beam_seconds INTEGER NOT NULL,
    beam_hours REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_beam_time_history_created ON beam_time_history(id);

CREATE TABLE IF NOT EXISTS users (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    username TEXT UNIQUE NOT NULL,
    real_name TEXT NOT NULL,
    dept TEXT DEFAULT '',
    password_hash TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT 'viewer',
    status TEXT NOT NULL DEFAULT 'active',
    upgrade_requested INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    last_login_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_users_role_status ON users(role, status);
"""

BEAM_TIME_HISTORY_SCHEMA_VERSION = "2"
BEAM_TIME_HISTORY_SCHEMA_KEY = "beam_time_history_schema_version"
BEIJING_TIME_MIGRATION_KEY = "time_beijing_migration_version"
BEIJING_TIME_MIGRATION_VERSION = "1"


def _ensure_beam_time_history_schema(conn: sqlite3.Connection) -> None:
    """一次性升级历史台账为双时间列结构；升级后仅增量持久化真实记录。"""
    conn.execute("CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_ms INTEGER NOT NULL)")
    row = conn.execute(
        "SELECT value FROM settings WHERE key=?", (BEAM_TIME_HISTORY_SCHEMA_KEY,)
    ).fetchone()
    if row is not None and str(row["value"]) == BEAM_TIME_HISTORY_SCHEMA_VERSION:
        return
    conn.execute("DROP TABLE IF EXISTS beam_time_history")
    conn.executescript(_SCHEMA)
    conn.execute(
        "INSERT OR REPLACE INTO settings(key, value, updated_ms) VALUES (?, ?, ?)",
        (BEAM_TIME_HISTORY_SCHEMA_KEY, BEAM_TIME_HISTORY_SCHEMA_VERSION, now_ms()),
    )


def _migrate_legacy_utc_timestamps(conn: sqlite3.Connection) -> None:
    """一次性把历史上按 UTC 落库的用户/查阅时间校正为北京时间（UTC+8）。

    仅转换 users.created_at / last_login_at 与 beam_time_history.created_at，
    绝不改动 start_utc / end_utc 及 runs 中的流控起止时间字段。
    """
    conn.execute(
        "CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_ms INTEGER NOT NULL)"
    )
    row = conn.execute(
        "SELECT value FROM settings WHERE key=?", (BEIJING_TIME_MIGRATION_KEY,)
    ).fetchone()
    if row is not None and str(row["value"]) == BEIJING_TIME_MIGRATION_VERSION:
        return
    conn.execute(
        "UPDATE users SET created_at = datetime(created_at, '+8 hours') "
        "WHERE created_at IS NOT NULL AND TRIM(created_at) <> '' "
        "AND datetime(created_at) IS NOT NULL"
    )
    conn.execute(
        "UPDATE users SET last_login_at = datetime(last_login_at, '+8 hours') "
        "WHERE last_login_at IS NOT NULL AND TRIM(last_login_at) <> '' "
        "AND datetime(last_login_at) IS NOT NULL"
    )
    conn.execute(
        "UPDATE beam_time_history SET created_at = datetime(created_at, '+8 hours') "
        "WHERE created_at IS NOT NULL AND TRIM(created_at) <> '' "
        "AND datetime(created_at) IS NOT NULL"
    )
    conn.execute(
        "INSERT OR REPLACE INTO settings(key, value, updated_ms) VALUES (?, ?, ?)",
        (BEIJING_TIME_MIGRATION_KEY, BEIJING_TIME_MIGRATION_VERSION, now_ms()),
    )
    conn.commit()


def now_ms() -> int:
    return time.time_ns() // 1_000_000


def beijing_now_text() -> str:
    """统一生成北京时间（UTC+8）文本，避免容器 UTC 时区导致落库慢 8 小时。"""
    return datetime.now(BEIJING_TZ).strftime("%Y-%m-%d %H:%M:%S")


def increment_sample_no(value: str) -> str:
    """B04 -> B05；保留前缀与数字宽度。"""
    match = re.match(r"^(.*?)(\d+)$", str(value or DEFAULT_SAMPLE_NO))
    if match is None:
        return "%s1" % (value or DEFAULT_SAMPLE_NO)
    prefix, digits = match.groups()
    number = int(digits) + 1
    width = max(len(digits), len(str(number)))
    return "%s%0*d" % (prefix, width, number)


def _encode_value(value) -> str | None:
    if value is None:
        return None
    if isinstance(value, (str, int, float, bool)):
        return str(value)
    return json.dumps(value, ensure_ascii=False, default=str)


class _SharedConnection:
    """把共享的 :memory: 连接包装成可 close() 的会话句柄。"""

    def __init__(self, conn: sqlite3.Connection):
        self._conn = conn

    def __getattr__(self, name):
        return getattr(self._conn, name)

    def __enter__(self):
        return self._conn.__enter__()

    def __exit__(self, exc_type, exc, tb):
        return self._conn.__exit__(exc_type, exc, tb)

    def close(self) -> None:
        return None


class AnisDB:
    def __init__(self, path: str = DEFAULT_DB_PATH):
        self._memory = path == ":memory:"
        self.path = path if self._memory else os.path.abspath(path)
        if not self._memory:
            project_root = os.path.realpath(PROJECT_DIR)
            db_root = os.path.realpath(os.path.dirname(self.path) or project_root)
            if os.path.commonpath([project_root, db_root]) != project_root:
                raise ValueError("数据库路径必须位于 %s 内: %s" % (PROJECT_DIR, self.path))
            parent = os.path.dirname(self.path)
            if parent:
                os.makedirs(parent, exist_ok=True)
        self._lock = threading.RLock()
        self._memory_conn: sqlite3.Connection | None = None
        self._init_schema()
        # 注量仅在 t1 结单时冻结，启动即清理任何未结单行的历史底数残留。
        self.clear_unfrozen_fluence_residue()

    def _connect(self) -> sqlite3.Connection:
        if self._memory:
            if self._memory_conn is None:
                self._memory_conn = sqlite3.connect(
                    ":memory:", timeout=10.0, check_same_thread=False
                )
                self._memory_conn.row_factory = sqlite3.Row
                self._memory_conn.execute("PRAGMA foreign_keys=ON")
            return _SharedConnection(self._memory_conn)
        conn = sqlite3.connect(self.path, timeout=10.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    def _init_schema(self) -> None:
        with self._lock:
            conn = self._connect()
            try:
                _ensure_beam_time_history_schema(conn)
                conn.executescript(_SCHEMA)
                _migrate_legacy_utc_timestamps(conn)
                columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
                for name, ddl in (
                    ("confirmed", "ALTER TABLE runs ADD COLUMN confirmed INTEGER NOT NULL DEFAULT 0"),
                    ("confirmed_ms", "ALTER TABLE runs ADD COLUMN confirmed_ms INTEGER"),
                    ("confirmed_by", "ALTER TABLE runs ADD COLUMN confirmed_by TEXT"),
                    ("user_id", "ALTER TABLE runs ADD COLUMN user_id TEXT"),
                    ("soft_runstarttime", "ALTER TABLE runs ADD COLUMN soft_runstarttime TEXT"),
                    ("soft_runendtime", "ALTER TABLE runs ADD COLUMN soft_runendtime TEXT"),
                    ("soft_runtime", "ALTER TABLE runs ADD COLUMN soft_runtime REAL"),
                    ("soft_beamtime", "ALTER TABLE runs ADD COLUMN soft_beamtime REAL"),
                    ("door_open_ms", "ALTER TABLE runs ADD COLUMN door_open_ms INTEGER"),
                    ("door_close_ms", "ALTER TABLE runs ADD COLUMN door_close_ms INTEGER"),
                    ("fluence_a", "ALTER TABLE runs ADD COLUMN fluence_a REAL"),
                    ("fluence_b", "ALTER TABLE runs ADD COLUMN fluence_b REAL"),
                    ("fluence_c", "ALTER TABLE runs ADD COLUMN fluence_c REAL"),
                    ("fluence_delta_a", "ALTER TABLE runs ADD COLUMN fluence_delta_a REAL"),
                    ("fluence_delta_b", "ALTER TABLE runs ADD COLUMN fluence_delta_b REAL"),
                    ("fluence_delta_c", "ALTER TABLE runs ADD COLUMN fluence_delta_c REAL"),
                ):
                    if name not in columns:
                        conn.execute(ddl)
                log_columns = {row["name"] for row in conn.execute("PRAGMA table_info(audit_logs)")}
                for name, ddl in (
                    ("category", "ALTER TABLE audit_logs ADD COLUMN category TEXT"),
                    ("message", "ALTER TABLE audit_logs ADD COLUMN message TEXT"),
                    ("note", "ALTER TABLE audit_logs ADD COLUMN note TEXT"),
                    ("note_by", "ALTER TABLE audit_logs ADD COLUMN note_by TEXT"),
                    ("note_at", "ALTER TABLE audit_logs ADD COLUMN note_at TEXT"),
                ):
                    if name not in log_columns:
                        conn.execute(ddl)
                conn.commit()
            finally:
                conn.close()

    def ensure_initial_admin(
        self,
        username: str = "admin",
        password: str | None = None,
        real_name: str = "系统管理员",
    ) -> bool:
        """没有管理员账号时创建初始管理员；返回是否新建。"""
        admin_name = (username or "admin").strip() or "admin"
        with self._lock:
            conn = self._connect()
            try:
                existing = conn.execute(
            "SELECT id FROM users WHERE role='admin' AND status='active' LIMIT 1"
                ).fetchone()
                if existing is not None:
                    return False
                row = conn.execute(
                    "SELECT id FROM users WHERE username=?", (admin_name,)
                ).fetchone()
                if row is not None:
                    conn.execute(
                        "UPDATE users SET role='admin', status='active', "
                        "upgrade_requested=0 WHERE id=?",
                        (int(row["id"]),),
                    )
                    conn.commit()
                    return False
                if not password:
                    return False
                conn.execute(
                    "INSERT INTO users(username, real_name, dept, password_hash, role, "
                    "status, upgrade_requested, created_at) VALUES (?, ?, '', ?, 'admin', "
                    "'active', 0, ?)",
                    (
                        admin_name,
                        (real_name or "系统管理员").strip() or "系统管理员",
                        hash_password(str(password)),
                        beijing_now_text(),
                    ),
                )
                conn.commit()
                return True
            finally:
                conn.close()

    def has_admin(self) -> bool:
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute(
                    "SELECT 1 FROM users WHERE role='admin' AND status='active' LIMIT 1"
                ).fetchone()
                return row is not None
            finally:
                conn.close()

    @staticmethod
    def _setting(conn: sqlite3.Connection, key: str, default: str | None = None):
        row = conn.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
        return row["value"] if row is not None else default

    def get_setting(self, key: str, default: str | None = None):
        with self._lock:
            conn = self._connect()
            try:
                return self._setting(conn, key, default)
            finally:
                conn.close()

    def set_setting(self, key: str, value: str, ts_ms: int | None = None) -> None:
        ts = now_ms() if ts_ms is None else int(ts_ms)
        with self._lock:
            conn = self._connect()
            try:
                conn.execute(
                    "INSERT INTO settings(key, value, updated_ms) VALUES (?, ?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value, "
                    "updated_ms=excluded.updated_ms",
                    (key, str(value), ts),
                )
                conn.commit()
            finally:
                conn.close()

    def mark_door_open(self, ts_ms: int, sample_no: str | None = None) -> int:
        ts = int(ts_ms)
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute(
                    "SELECT id FROM runs WHERE t1_ms IS NULL AND t0_ms IS NULL "
                    "ORDER BY id DESC LIMIT 1"
                ).fetchone()
                if row is None:
                    current_sample = sample_no or self._setting(
                        conn, "sample_no", DEFAULT_SAMPLE_NO
                    ) or DEFAULT_SAMPLE_NO
                    cur = conn.execute(
                        "INSERT INTO runs(sample_no, status, door_open_ms, created_ms, updated_ms) "
                        "VALUES (?, ?, ?, ?, ?)",
                        (current_sample, STATUS_SWAPPING, ts, ts, ts),
                    )
                    run_id = int(cur.lastrowid)
                else:
                    run_id = int(row["id"])
                    if sample_no:
                        conn.execute(
                            "UPDATE runs SET sample_no=?, status=?, door_open_ms=?, updated_ms=? "
                            "WHERE id=?",
                            (sample_no, STATUS_SWAPPING, ts, ts, run_id),
                        )
                    else:
                        conn.execute(
                            "UPDATE runs SET status=?, door_open_ms=?, updated_ms=? WHERE id=?",
                            (STATUS_SWAPPING, ts, ts, run_id),
                        )
                conn.commit()
                return run_id
            finally:
                conn.close()

    def mark_door_closed(self, ts_ms: int, sample_no: str | None = None) -> int:
        ts = int(ts_ms)
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute(
                    "SELECT id FROM runs WHERE t1_ms IS NULL AND t0_ms IS NULL "
                    "ORDER BY id DESC LIMIT 1"
                ).fetchone()
                if row is None:
                    current_sample = sample_no or self._setting(
                        conn, "sample_no", DEFAULT_SAMPLE_NO
                    ) or DEFAULT_SAMPLE_NO
                    cur = conn.execute(
                        "INSERT INTO runs(sample_no, status, door_close_ms, created_ms, updated_ms) "
                        "VALUES (?, ?, ?, ?, ?)",
                        (current_sample, STATUS_WAITING, ts, ts, ts),
                    )
                    run_id = int(cur.lastrowid)
                else:
                    run_id = int(row["id"])
                    if sample_no:
                        conn.execute(
                            "UPDATE runs SET sample_no=?, status=?, door_close_ms=?, updated_ms=? "
                            "WHERE id=?",
                            (sample_no, STATUS_WAITING, ts, ts, run_id),
                        )
                    else:
                        conn.execute(
                            "UPDATE runs SET status=?, door_close_ms=?, updated_ms=? WHERE id=?",
                            (STATUS_WAITING, ts, ts, run_id),
                        )
                conn.commit()
                return run_id
            finally:
                conn.close()

    def lock_run_snapshot(self, t0_ms: int, snapshot: dict) -> int:
        ts = int(t0_ms)
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute(
                    "SELECT id FROM runs WHERE t1_ms IS NULL AND t0_ms IS NULL "
                    "AND status IN (?, ?) "
                    "ORDER BY id DESC LIMIT 1"
                    , (STATUS_SWAPPING, STATUS_WAITING)
                ).fetchone()
                values = {
                    "run_no": snapshot.get("run_no"),
                    "status": STATUS_BEAM_ON,
                    "proposal_id": snapshot.get("proposal_id"),
                    "user_id": snapshot.get("user_id"),
                    "exp_desc": snapshot.get("exp_desc"),
                    "beamsize": snapshot.get("beamsize"),
                    "gongkuang_raw": snapshot.get("gongkuang_raw"),
                    "code": snapshot.get("code"),
                    "channels": snapshot.get("channels"),
                    "fc": snapshot.get("fc"),
                    "tf": snapshot.get("tf"),
                    "magnet": snapshot.get("magnet"),
                    "power_kw": snapshot.get("power_kw"),
                    "soft_runstarttime": snapshot.get("soft_runstarttime"),
                    "soft_runtime": snapshot.get("soft_runtime"),
                    "soft_beamtime": snapshot.get("soft_beamtime"),
                    "t0_ms": ts,
                    "fluence_a": snapshot.get("fluence_a"),
                    "fluence_b": snapshot.get("fluence_b"),
                    "fluence_c": snapshot.get("fluence_c"),
                    "door_open_ms": snapshot.get("door_open_ms"),
                    "door_close_ms": snapshot.get("door_close_ms"),
                    "updated_ms": now_ms(),
                }
                if row is None:
                    values["sample_no"] = snapshot.get("sample_no") or self._setting(
                        conn, "sample_no", DEFAULT_SAMPLE_NO
                    )
                    values["created_ms"] = values["updated_ms"]
                    columns = list(values)
                    cur = conn.execute(
                        "INSERT INTO runs(%s) VALUES (%s)"
                        % (", ".join(columns), ", ".join("?" for _ in columns)),
                        tuple(values[column] for column in columns),
                    )
                    run_id = int(cur.lastrowid)
                else:
                    run_id = int(row["id"])
                    # 门时间属于本次 Run 的周期快照：必须整组覆盖，不能沿用
                    # 草稿行或更早周期残留的 COALESCE 旧值。
                    assignments = ", ".join(
                        "%s=COALESCE(?, %s)" % (column, column)
                        if column not in ("door_open_ms", "door_close_ms")
                        else "%s=?" % column
                        for column in values
                    )
                    conn.execute(
                        "UPDATE runs SET %s WHERE id=?" % assignments,
                        tuple(values[column] for column in values) + (run_id,),
                    )
                conn.commit()
                return run_id
            finally:
                conn.close()

    def discard_unstarted_door_drafts(self) -> int:
        """删除尚未进入 t0 的空白换样草稿行，防止重启后跨周期复用门时间。"""
        with self._lock:
            conn = self._connect()
            try:
                cur = conn.execute(
                    "DELETE FROM runs WHERE t0_ms IS NULL AND t1_ms IS NULL "
                    "AND (door_open_ms IS NOT NULL OR door_close_ms IS NOT NULL)"
                )
                conn.commit()
                return max(cur.rowcount, 0)
            finally:
                conn.close()

    def finalize_run(
        self,
        run_id: int,
        t1_ms: int,
        duration_s: float | None,
        classification: str,
        fluence_end_a: float | None = None,
        fluence_end_b: float | None = None,
        fluence_end_c: float | None = None,
        fluence_delta_a: float | None = None,
        fluence_delta_b: float | None = None,
        fluence_delta_c: float | None = None,
        soft_runendtime: str | None = None,
        soft_runtime: float | None = None,
        soft_beamtime: float | None = None,
    ) -> None:
        with self._lock:
            conn = self._connect()
            try:
                # 注量在 t1 结单瞬间一次性冻结：仅允许写入尚未结单的行，
                # 已归档（t1_ms 非空）的历史记录不会再被任何后续调用改写。
                conn.execute(
                    "UPDATE runs SET status=?, classification=?, t1_ms=?, duration_s=?, "
                    "fluence_a=?, fluence_b=?, fluence_c=?, "
                    "fluence_delta_a=?, fluence_delta_b=?, fluence_delta_c=?, "
                    "soft_runendtime=COALESCE(?, soft_runendtime), "
                    "soft_runtime=COALESCE(?, soft_runtime), "
                    "soft_beamtime=COALESCE(?, soft_beamtime), "
                    "updated_ms=? WHERE id=? AND t1_ms IS NULL",
                    (
                        STATUS_RUN_END,
                        classification,
                        int(t1_ms),
                        None if duration_s is None else float(duration_s),
                        fluence_end_a,
                        fluence_end_b,
                        fluence_end_c,
                        fluence_delta_a,
                        fluence_delta_b,
                        fluence_delta_c,
                        soft_runendtime,
                        soft_runtime,
                        soft_beamtime,
                        now_ms(),
                        int(run_id),
                    ),
                )
                conn.commit()
            finally:
                conn.close()

    def log_event(
        self,
        event: str,
        ts_ms: int | None = None,
        pv: str | None = None,
        value=None,
        detail: str | None = None,
        run_id: int | None = None,
        category: str | None = None,
        message: str | None = None,
    ) -> int:
        ts = now_ms() if ts_ms is None else int(ts_ms)
        with self._lock:
            conn = self._connect()
            try:
                cur = conn.execute(
                    "INSERT INTO audit_logs(ts_ms, event, category, message, pv, value, "
                    "detail, run_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (ts, event, category, message, pv, _encode_value(value), detail, run_id),
                )
                conn.commit()
                return int(cur.lastrowid)
            finally:
                conn.close()

    def get_run(self, run_id: int) -> dict | None:
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute("SELECT * FROM runs WHERE id=?", (int(run_id),)).fetchone()
                return dict(row) if row is not None else None
            finally:
                conn.close()

    def latest_run(self) -> dict | None:
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute("SELECT * FROM runs ORDER BY id DESC LIMIT 1").fetchone()
                return dict(row) if row is not None else None
            finally:
                conn.close()

    def list_audit_logs(self, limit: int = 50) -> list[dict]:
        with self._lock:
            conn = self._connect()
            try:
                rows = conn.execute(
                    "SELECT * FROM audit_logs ORDER BY id DESC LIMIT ?", (int(limit),)
                ).fetchall()
                return [dict(row) for row in rows]
            finally:
                conn.close()

    def update_audit_log_note(
        self,
        log_id: int,
        note: str | None,
        note_by: str | None = None,
        note_at: str | None = None,
    ) -> dict | None:
        """仅更新日志批注三字段，绝不改动原始日志内容。"""
        clean_note = str(note or "").strip()
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute(
                    "SELECT * FROM audit_logs WHERE id=?", (int(log_id),)
                ).fetchone()
                if row is None:
                    return None
                if clean_note:
                    clean_by = str(note_by or "").strip() or None
                    clean_at = str(note_at or "").strip() or beijing_now_text()
                    conn.execute(
                        "UPDATE audit_logs SET note=?, note_by=?, note_at=? WHERE id=?",
                        (clean_note, clean_by, clean_at, int(log_id)),
                    )
                else:
                    conn.execute(
                        "UPDATE audit_logs SET note=NULL, note_by=NULL, note_at=NULL WHERE id=?",
                        (int(log_id),),
                    )
                conn.commit()
                updated = conn.execute(
                    "SELECT * FROM audit_logs WHERE id=?", (int(log_id),)
                ).fetchone()
                return dict(updated) if updated is not None else None
            finally:
                conn.close()

    # --- 有效束流时间查阅历史（永久留存，不提供删除） ------------------
    def add_beam_time_history(
        self,
        mode: str,
        label: str | None,
        start_utc: str,
        end_utc: str,
        beam_seconds: int,
        beam_hours: float,
        created_at: str | None = None,
    ) -> int:
        stamp = created_at or beijing_now_text()
        with self._lock:
            conn = self._connect()
            try:
                cur = conn.execute(
                    "INSERT INTO beam_time_history(created_at, mode, label, start_utc, "
                    "end_utc, beam_seconds, beam_hours) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        stamp,
                        mode,
                        (label or "").strip() or "--",
                        start_utc,
                        end_utc,
                        int(beam_seconds),
                        round(float(beam_hours), 2),
                    ),
                )
                conn.commit()
                return int(cur.lastrowid)
            finally:
                conn.close()

    def list_beam_time_history(self, limit: int = 500) -> list[dict]:
        capped = max(1, min(int(limit), 5000))
        with self._lock:
            conn = self._connect()
            try:
                rows = conn.execute(
                    "SELECT id, created_at, mode, COALESCE(NULLIF(TRIM(label), ''), '--') AS label, "
                    "start_utc, end_utc, beam_seconds, beam_hours "
                    "FROM beam_time_history ORDER BY id DESC LIMIT ?",
                    (capped,),
                ).fetchall()
                return [dict(row) for row in rows]
            finally:
                conn.close()

    # --- 用户与三级权限 -------------------------------------------------
    @staticmethod
    def _public_user(row: sqlite3.Row | dict | None) -> dict | None:
        if row is None:
            return None
        data = dict(row)
        allowed = (
            "id",
            "username",
            "real_name",
            "dept",
            "role",
            "status",
            "upgrade_requested",
            "created_at",
            "last_login_at",
        )
        return {key: data.get(key) for key in allowed}

    def create_user(
        self,
        username: str,
        real_name: str,
        password_hash: str,
        dept: str = "",
        role: str = "viewer",
        upgrade_requested: int = 0,
        status: str = "active",
    ) -> dict:
        stamp = beijing_now_text()
        with self._lock:
            conn = self._connect()
            try:
                cur = conn.execute(
                    "INSERT INTO users(username, real_name, dept, password_hash, role, "
                    "status, upgrade_requested, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        str(username).strip(),
                        str(real_name).strip(),
                        str(dept or "").strip(),
                        str(password_hash),
                        str(role),
                        str(status),
                        1 if upgrade_requested else 0,
                        stamp,
                    ),
                )
                conn.commit()
                row = conn.execute("SELECT * FROM users WHERE id=?", (int(cur.lastrowid),)).fetchone()
                return self._public_user(row) or {}
            finally:
                conn.close()

    def get_user_by_username(self, username: str) -> dict | None:
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute(
                    "SELECT * FROM users WHERE username=?", (str(username).strip(),)
                ).fetchone()
                return dict(row) if row is not None else None
            finally:
                conn.close()

    def get_user(self, user_id: int) -> dict | None:
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute("SELECT * FROM users WHERE id=?", (int(user_id),)).fetchone()
                return dict(row) if row is not None else None
            finally:
                conn.close()

    def get_public_user(self, user_id: int) -> dict | None:
        return self._public_user(self.get_user(user_id))

    def list_users(self) -> list[dict]:
        with self._lock:
            conn = self._connect()
            try:
                rows = conn.execute(
                    "SELECT id, username, real_name, dept, role, status, upgrade_requested, "
                    "created_at, last_login_at FROM users ORDER BY id ASC"
                ).fetchall()
                return [dict(row) for row in rows]
            finally:
                conn.close()

    def mark_user_login(self, user_id: int) -> None:
        stamp = beijing_now_text()
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("UPDATE users SET last_login_at=? WHERE id=?", (stamp, int(user_id)))
                conn.commit()
            finally:
                conn.close()

    def change_user_password(self, user_id: int, new_password_hash: str) -> None:
        with self._lock:
            conn = self._connect()
            try:
                cur = conn.execute(
                    "UPDATE users SET password_hash=? WHERE id=?",
                    (str(new_password_hash), int(user_id)),
                )
                if cur.rowcount <= 0:
                    raise KeyError("用户不存在")
                conn.commit()
            finally:
                conn.close()

    def delete_user(self, target_user_id: int, actor_user_id: int) -> None:
        """删除用户；禁止删除自己或最后一个活跃管理员。"""
        target_id = int(target_user_id)
        actor_id = int(actor_user_id)
        if target_id == actor_id:
            raise PermissionError("不能删除当前登录的管理员自己")
        with self._lock:
            conn = self._connect()
            try:
                target = conn.execute("SELECT * FROM users WHERE id=?", (target_id,)).fetchone()
                if target is None:
                    raise KeyError("用户不存在")
                if target["role"] == "admin" and target["status"] == "active":
                    admins = conn.execute(
                        "SELECT COUNT(*) AS n FROM users WHERE role='admin' AND status='active'"
                    ).fetchone()["n"]
                    if int(admins) <= 1:
                        raise PermissionError("不能删除最后一个活跃管理员")
                conn.execute("DELETE FROM users WHERE id=?", (target_id,))
                conn.commit()
            finally:
                conn.close()

    def update_user_admin(
        self,
        target_user_id: int,
        actor_user_id: int,
        role: str | None = None,
        status: str | None = None,
        approve_upgrade: bool = False,
    ) -> dict:
        """管理员修改用户；拒绝自禁用和撤销最后一个管理员。"""
        target_id = int(target_user_id)
        actor_id = int(actor_user_id)
        if role is not None and role not in ROLES:
            raise ValueError("角色必须是 admin / operator / viewer")
        if status is not None and status not in STATUSES:
            raise ValueError("账号状态必须是 active / disabled")
        with self._lock:
            conn = self._connect()
            try:
                target = conn.execute("SELECT * FROM users WHERE id=?", (target_id,)).fetchone()
                if target is None:
                    raise KeyError("用户不存在")
                if target_id == actor_id and status == "disabled":
                    raise PermissionError("管理员不能禁用自己")
                if target_id == actor_id and role is not None and role != "admin":
                    raise PermissionError("管理员不能撤销自己的管理员权限")
                new_role = target["role"] if role is None else role
                if approve_upgrade and role is None and new_role == "viewer":
                    new_role = "operator"
                new_status = target["status"] if status is None else status
                if target["role"] == "admin" and new_role != "admin":
                    admins = conn.execute(
                        "SELECT COUNT(*) AS n FROM users WHERE role='admin' AND status='active'"
                    ).fetchone()["n"]
                    if int(admins) <= 1:
                        raise PermissionError("不能撤销最后一个管理员")
                if target["role"] == "admin" and new_status == "disabled":
                    admins = conn.execute(
                        "SELECT COUNT(*) AS n FROM users WHERE role='admin' AND status='active'"
                    ).fetchone()["n"]
                    if int(admins) <= 1:
                        raise PermissionError("不能禁用最后一个管理员")
                upgrade_requested = 0 if approve_upgrade or role is not None else target["upgrade_requested"]
                conn.execute(
                    "UPDATE users SET role=?, status=?, upgrade_requested=? WHERE id=?",
                    (new_role, new_status, int(upgrade_requested), target_id),
                )
                conn.commit()
                row = conn.execute("SELECT * FROM users WHERE id=?", (target_id,)).fetchone()
                return self._public_user(row) or {}
            finally:
                conn.close()

    # --- Step 3 API helpers -------------------------------------------
    def _build_runs_where(
        self,
        category: str | None = None,
        start_ms: int | None = None,
        end_ms: int | None = None,
        keyword: str | None = None,
    ) -> tuple[str, list]:
        condition = _RUN_FILTERS.get((category or "").strip().upper())
        clauses: list[str] = []
        params: list = []
        if condition:
            clauses.append("(%s)" % condition)
        if start_ms is not None:
            clauses.append("COALESCE(t0_ms, created_ms) >= ?")
            params.append(int(start_ms))
        if end_ms is not None:
            clauses.append("COALESCE(t0_ms, created_ms) <= ?")
            params.append(int(end_ms))
        text = (keyword or "").strip()
        if text:
            like = "%" + text + "%"
            run_like = "%" + text.lstrip("#") + "%"
            clauses.append(
                "(CAST(run_no AS TEXT) LIKE ? OR COALESCE(proposal_id, '') LIKE ? "
                "OR COALESCE(user_id, '') LIKE ? OR COALESCE(exp_desc, '') LIKE ? "
                "OR COALESCE(sample_no, '') LIKE ?)"
            )
            params.extend([run_like, like, like, like, like])
        if not clauses:
            return "", params
        return " WHERE " + " AND ".join(clauses), params

    @staticmethod
    def _normalize_run_row(row: dict) -> dict:
        record_classification = row.get("classification")
        display_status = _display_run_status(row)
        # 台账对外只暴露两种状态；内部正式/调试分类转换为布尔标志供前端统计。
        row["is_debug"] = bool(
            record_classification and record_classification != STATUS_FORMAL
        )
        row["is_formal"] = record_classification == STATUS_FORMAL
        row["status"] = display_status
        row["classification"] = display_status
        return row

    def list_runs(
        self,
        limit: int = 200,
        category: str | None = None,
        start_ms: int | None = None,
        end_ms: int | None = None,
        keyword: str | None = None,
    ) -> list[dict]:
        where_sql, params = self._build_runs_where(
            category=category,
            start_ms=start_ms,
            end_ms=end_ms,
            keyword=keyword,
        )
        sql = "SELECT * FROM runs" + where_sql
        sql += " ORDER BY id DESC LIMIT ?"
        params.append(int(limit))
        with self._lock:
            conn = self._connect()
            try:
                rows = [dict(row) for row in conn.execute(sql, tuple(params))]
                return [self._normalize_run_row(row) for row in rows]
            finally:
                conn.close()

    def count_runs(
        self,
        category: str | None = None,
        start_ms: int | None = None,
        end_ms: int | None = None,
        keyword: str | None = None,
    ) -> int:
        where_sql, params = self._build_runs_where(
            category=category,
            start_ms=start_ms,
            end_ms=end_ms,
            keyword=keyword,
        )
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute(
                    "SELECT COUNT(*) AS n FROM runs" + where_sql, tuple(params)
                ).fetchone()
                return int(row["n"])
            finally:
                conn.close()

    def summarize_runs_for_period(self, start_ms: int, end_ms: int) -> dict:
        """汇总指定时段内的 Run 总数与已归档束流时长（全量统计，不受分页影响）。"""
        start = int(start_ms)
        end = int(end_ms)
        with self._lock:
            conn = self._connect()
            try:
                summary = conn.execute(
                    "SELECT COUNT(*) AS total_runs, "
                    "COALESCE(SUM(CASE WHEN t1_ms IS NOT NULL THEN COALESCE(duration_s, 0) ELSE 0 END), 0) AS total_duration_s "
                    "FROM runs WHERE t0_ms IS NOT NULL AND t0_ms >= ? AND t0_ms <= ?",
                    (start, end),
                ).fetchone()
                return {
                    "total_runs": int(summary["total_runs"] or 0),
                    "total_duration_s": float(summary["total_duration_s"] or 0.0),
                }
            finally:
                conn.close()

    def list_runs_paged(
        self,
        page: int = 1,
        page_size: int = 20,
        category: str | None = None,
        keyword: str | None = None,
        start_ms: int | None = None,
        end_ms: int | None = None,
    ) -> dict:
        page = max(1, int(page))
        page_size = max(10, min(int(page_size), 200))
        where_sql, params = self._build_runs_where(
            category=category,
            start_ms=start_ms,
            end_ms=end_ms,
            keyword=keyword,
        )
        with self._lock:
            conn = self._connect()
            try:
                total = int(
                    conn.execute(
                        "SELECT COUNT(*) AS n FROM runs" + where_sql, tuple(params)
                    ).fetchone()["n"]
                )
                total_pages = max(1, (total + page_size - 1) // page_size)
                if page > total_pages:
                    page = total_pages
                offset = (page - 1) * page_size
                rows = [
                    dict(row)
                    for row in conn.execute(
                        "SELECT * FROM runs" + where_sql
                        + " ORDER BY id DESC LIMIT ? OFFSET ?",
                        tuple(params) + (page_size, offset),
                    )
                ]
                all_total = int(
                    conn.execute("SELECT COUNT(*) AS n FROM runs").fetchone()["n"]
                )
                return {
                    "items": [self._normalize_run_row(row) for row in rows],
                    "total": total,
                    "page": page,
                    "page_size": page_size,
                    "total_pages": total_pages,
                    "all_total": all_total,
                }
            finally:
                conn.close()

    def list_logs(
        self,
        limit: int = 200,
        category: str | None = None,
        start_ms: int | None = None,
        end_ms: int | None = None,
    ) -> list[dict]:
        categories = [
            item.strip().upper()
            for item in (category or "").split(",")
            if item.strip()
        ]
        sql = "SELECT * FROM audit_logs"
        params: list = []
        clauses = []
        for item in categories:
            clause = "(category = ?"
            params.append(item)
            # 兼容早期未写 category 的历史日志
            for keyword in _LOG_FILTERS.get(item, ()):
                clause += " OR event LIKE ?"
                params.append("%" + keyword + "%")
            clauses.append(clause + ")")
        where: list[str] = []
        if clauses:
            where.append("(" + " OR ".join(clauses) + ")")
        if start_ms is not None:
            where.append("ts_ms >= ?")
            params.append(int(start_ms))
        if end_ms is not None:
            where.append("ts_ms <= ?")
            params.append(int(end_ms))
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY id DESC LIMIT ?"
        params.append(int(limit))
        with self._lock:
            conn = self._connect()
            try:
                return [dict(row) for row in conn.execute(sql, tuple(params))]
            finally:
                conn.close()

    def count_shutter_opens_in_ranges(
        self, ranges: list[tuple[int, int]]
    ) -> list[int]:
        """按给定毫秒闭区间统计“中子开关开启（t0）”事件条数（单次查询聚合）。

        仅统计 SHUTTER 类且真正表示开启（t0）的事件，排除“中子开关开启脉冲回落”。
        """
        if not ranges:
            return []
        min_start = min(int(start_ms) for start_ms, _ in ranges)
        max_end = max(int(end_ms) for _, end_ms in ranges)
        with self._lock:
            conn = self._connect()
            try:
                rows = conn.execute(
                    "SELECT ts_ms, event, message FROM audit_logs "
                    "WHERE category = 'SHUTTER' AND ts_ms >= ? AND ts_ms <= ? "
                    "AND (event = 'Shutter开启 t0' "
                    "OR (message LIKE '%中子开关开启%' "
                    "AND message NOT LIKE '%中子开关开启脉冲%'))",
                    (min_start, max_end),
                ).fetchall()
            finally:
                conn.close()
        counts = [0] * len(ranges)
        for row in rows:
            ts = int(row["ts_ms"] or 0)
            for idx, (start_ms, end_ms) in enumerate(ranges):
                if int(start_ms) <= ts <= int(end_ms):
                    counts[idx] += 1
                    break
        return counts

    def confirm_run(self, run_id: int, confirmed: bool = True,
                    operator: str | None = None, ts_ms: int | None = None) -> dict | None:
        ts = now_ms() if ts_ms is None else int(ts_ms)
        with self._lock:
            conn = self._connect()
            try:
                conn.execute(
                    "UPDATE runs SET confirmed=?, confirmed_ms=?, confirmed_by=?, updated_ms=? "
                    "WHERE id=?",
                    (1 if confirmed else 0, ts if confirmed else None, operator, ts, int(run_id)),
                )
                conn.commit()
                row = conn.execute("SELECT * FROM runs WHERE id=?", (int(run_id),)).fetchone()
                return dict(row) if row is not None else None
            finally:
                conn.close()

    def pending_run(self) -> dict | None:
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute(
                    "SELECT * FROM runs WHERE t0_ms IS NULL AND t1_ms IS NULL "
                    "ORDER BY id DESC LIMIT 1"
                ).fetchone()
                return dict(row) if row is not None else None
            finally:
                conn.close()

    def get_settings(self) -> dict[str, str]:
        with self._lock:
            conn = self._connect()
            try:
                rows = conn.execute("SELECT key, value FROM settings").fetchall()
                values = {row["key"]: row["value"] for row in rows}
                values.setdefault("sample_no", DEFAULT_SAMPLE_NO)
                return values
            finally:
                conn.close()

    def update_settings(self, updates: dict[str, str], ts_ms: int | None = None) -> dict[str, str]:
        ts = now_ms() if ts_ms is None else int(ts_ms)
        # 样品号/课题编号/束斑均为只读 PV，仅双角色值班人员允许本地记录。
        # leaders / participants 为前端多选数组，统一以 JSON 字符串落库。
        allowed = {"operator", "leaders", "participants"}
        clean: dict[str, str] = {}
        for key, value in updates.items():
            if key not in allowed or value is None:
                continue
            if isinstance(value, (list, tuple)):
                clean[key] = json.dumps(list(value), ensure_ascii=False)
            else:
                clean[key] = str(value)
        with self._lock:
            conn = self._connect()
            try:
                for key, value in clean.items():
                    conn.execute(
                        "INSERT INTO settings(key, value, updated_ms) VALUES (?, ?, ?) "
                        "ON CONFLICT(key) DO UPDATE SET value=excluded.value, "
                        "updated_ms=excluded.updated_ms",
                        (key, value, ts),
                    )
                conn.commit()
            finally:
                conn.close()
        return self.get_settings()

    def open_irradiation_session(self) -> dict | None:
        """查找最近一条已建 t0、尚未结单的「出束辐照中」会话。"""
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute(
                    "SELECT * FROM runs WHERE t0_ms IS NOT NULL AND t1_ms IS NULL "
                    "ORDER BY id DESC LIMIT 1"
                ).fetchone()
                return dict(row) if row is not None else None
            finally:
                conn.close()

    def mark_session_recovered(self, run_id: int, ts_ms: int | None = None) -> None:
        ts = now_ms() if ts_ms is None else int(ts_ms)
        with self._lock:
            conn = self._connect()
            try:
                # 未结单会话的注量尚未冻结：清掉旧版本在 t0 写入的起始底数，
                # 使其回到“待 t1 冻结”状态（无值时为 NULL）。
                conn.execute(
                    "UPDATE runs SET updated_ms=?, fluence_a=NULL, fluence_b=NULL, "
                    "fluence_c=NULL, fluence_delta_a=NULL, fluence_delta_b=NULL, "
                    "fluence_delta_c=NULL WHERE id=? AND t1_ms IS NULL",
                    (ts, int(run_id)),
                )
                conn.commit()
            finally:
                conn.close()

    def clear_unfrozen_fluence(self, run_id: int) -> None:
        """清理未结单 Run 的注量残留，已结单（t1_ms 非空）行永不改动。"""
        with self._lock:
            conn = self._connect()
            try:
                conn.execute(
                    "UPDATE runs SET fluence_a=NULL, fluence_b=NULL, fluence_c=NULL, "
                    "fluence_delta_a=NULL, fluence_delta_b=NULL, fluence_delta_c=NULL "
                    "WHERE id=? AND t1_ms IS NULL",
                    (int(run_id),),
                )
                conn.commit()
            finally:
                conn.close()

    def clear_unfrozen_fluence_residue(self) -> int:
        """一次性清理所有未结单行的旧版 t0 注量底数，返回受影响行数。"""
        with self._lock:
            conn = self._connect()
            try:
                cur = conn.execute(
                    "UPDATE runs SET fluence_a=NULL, fluence_b=NULL, fluence_c=NULL, "
                    "fluence_delta_a=NULL, fluence_delta_b=NULL, fluence_delta_c=NULL "
                    "WHERE t1_ms IS NULL AND (fluence_a IS NOT NULL "
                    "OR fluence_b IS NOT NULL OR fluence_c IS NOT NULL "
                    "OR fluence_delta_a IS NOT NULL OR fluence_delta_b IS NOT NULL "
                    "OR fluence_delta_c IS NOT NULL)"
                )
                conn.commit()
                return max(cur.rowcount, 0)
            finally:
                conn.close()

_RUN_FILTERS = {
    "SHUTTER": "(t0_ms IS NOT NULL OR t1_ms IS NOT NULL)",
    "DOOR": "(door_open_ms IS NOT NULL OR door_close_ms IS NOT NULL)",
    "DAQ": "run_no IS NOT NULL",
    "CONFIG": "gongkuang_raw IS NOT NULL",
    "INTERLOCK": "classification = '调试/未启流控'",
}


def _display_run_status(row: dict) -> str:
    """台账展示仅保留「出束中」与「Run结束」两种状态。"""
    if row.get("t0_ms") is not None and row.get("t1_ms") is None:
        return STATUS_BEAM_ON
    return STATUS_RUN_END

_LOG_FILTERS = {
    "SHUTTER": ["快门", "Shutter", "SHTR", "归档"],
    "DOOR": ["屏蔽门", "DOOR", "PPS"],
    "DAQ": ["Run号", "run_no", "流控", "DAQ"],
    "CONFIG": ["工况", "gongkuang", "配置", "设置"],
    "INTERLOCK": ["联锁", "闭锁", "INTERLOCK", "调试"],
}


__all__ = [
    "AnisDB",
    "BEIJING_TZ",
    "DEFAULT_DB_PATH",
    "DEFAULT_SAMPLE_NO",
    "STATUS_BEAM_ON",
    "STATUS_RUN_END",
    "STATUS_DEBUG",
    "STATUS_FORMAL",
    "STATUS_SWAPPING",
    "STATUS_WAITING",
    "beijing_now_text",
    "increment_sample_no",
    "now_ms",
]
