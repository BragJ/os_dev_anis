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

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_DB_PATH = os.path.join(PROJECT_DIR, "data", "anis.db")
DEFAULT_SAMPLE_NO = "B04"

STATUS_SWAPPING = "换样中"
STATUS_WAITING = "待出束"
STATUS_BEAM_ON = "出束中"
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
    door_open_ms INTEGER,
    door_close_ms INTEGER,
    t0_ms INTEGER,
    t1_ms INTEGER,
    duration_s REAL,
    fluence_start REAL,
    fluence_end REAL,
    fluence_delta REAL,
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
    pv TEXT,
    value TEXT,
    detail TEXT,
    run_id INTEGER,
    FOREIGN KEY(run_id) REFERENCES runs(id)
);

CREATE INDEX IF NOT EXISTS idx_audit_ts ON audit_logs(ts_ms);
CREATE INDEX IF NOT EXISTS idx_audit_event ON audit_logs(event);

CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_ms INTEGER NOT NULL
);
"""


def now_ms() -> int:
    return time.time_ns() // 1_000_000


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
                conn.executescript(_SCHEMA)
                columns = {row["name"] for row in conn.execute("PRAGMA table_info(runs)")}
                for name, ddl in (
                    ("confirmed", "ALTER TABLE runs ADD COLUMN confirmed INTEGER NOT NULL DEFAULT 0"),
                    ("confirmed_ms", "ALTER TABLE runs ADD COLUMN confirmed_ms INTEGER"),
                    ("confirmed_by", "ALTER TABLE runs ADD COLUMN confirmed_by TEXT"),
                ):
                    if name not in columns:
                        conn.execute(ddl)
                conn.commit()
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

    def bump_sample_no(self, ts_ms: int | None = None) -> str:
        ts = now_ms() if ts_ms is None else int(ts_ms)
        with self._lock:
            conn = self._connect()
            try:
                current = self._setting(conn, "sample_no", DEFAULT_SAMPLE_NO) or DEFAULT_SAMPLE_NO
                new_value = increment_sample_no(current)
                conn.execute(
                    "INSERT INTO settings(key, value, updated_ms) VALUES ('sample_no', ?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value, "
                    "updated_ms=excluded.updated_ms",
                    (new_value, ts),
                )
                conn.commit()
                return new_value
            finally:
                conn.close()

    def mark_door_open(self, ts_ms: int) -> int:
        ts = int(ts_ms)
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute(
                    "SELECT id FROM runs WHERE t1_ms IS NULL AND t0_ms IS NULL "
                    "ORDER BY id DESC LIMIT 1"
                ).fetchone()
                if row is None:
                    sample_no = self._setting(conn, "sample_no", DEFAULT_SAMPLE_NO) or DEFAULT_SAMPLE_NO
                    cur = conn.execute(
                        "INSERT INTO runs(sample_no, status, door_open_ms, created_ms, updated_ms) "
                        "VALUES (?, ?, ?, ?, ?)",
                        (sample_no, STATUS_SWAPPING, ts, ts, ts),
                    )
                    run_id = int(cur.lastrowid)
                else:
                    run_id = int(row["id"])
                    conn.execute(
                        "UPDATE runs SET status=?, door_open_ms=?, updated_ms=? WHERE id=?",
                        (STATUS_SWAPPING, ts, ts, run_id),
                    )
                conn.commit()
                return run_id
            finally:
                conn.close()

    def mark_door_closed(self, ts_ms: int, sample_no: str) -> int:
        ts = int(ts_ms)
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute(
                    "SELECT id FROM runs WHERE t1_ms IS NULL AND t0_ms IS NULL "
                    "ORDER BY id DESC LIMIT 1"
                ).fetchone()
                if row is None:
                    cur = conn.execute(
                        "INSERT INTO runs(sample_no, status, door_close_ms, created_ms, updated_ms) "
                        "VALUES (?, ?, ?, ?, ?)",
                        (sample_no, STATUS_WAITING, ts, ts, ts),
                    )
                    run_id = int(cur.lastrowid)
                else:
                    run_id = int(row["id"])
                    conn.execute(
                        "UPDATE runs SET sample_no=?, status=?, door_close_ms=?, updated_ms=? "
                        "WHERE id=?",
                        (sample_no, STATUS_WAITING, ts, ts, run_id),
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
                    "ORDER BY id DESC LIMIT 1"
                ).fetchone()
                values = {
                    "run_no": snapshot.get("run_no"),
                    "status": STATUS_BEAM_ON,
                    "proposal_id": snapshot.get("proposal_id"),
                    "exp_desc": snapshot.get("exp_desc"),
                    "beamsize": snapshot.get("beamsize"),
                    "gongkuang_raw": snapshot.get("gongkuang_raw"),
                    "code": snapshot.get("code"),
                    "channels": snapshot.get("channels"),
                    "fc": snapshot.get("fc"),
                    "tf": snapshot.get("tf"),
                    "magnet": snapshot.get("magnet"),
                    "power_kw": snapshot.get("power_kw"),
                    "t0_ms": ts,
                    "fluence_start": snapshot.get("fluence_start"),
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
                    assignments = ", ".join(
                        "%s=COALESCE(?, %s)" % (column, column) for column in values
                    )
                    conn.execute(
                        "UPDATE runs SET %s WHERE id=?" % assignments,
                        tuple(values[column] for column in values) + (run_id,),
                    )
                conn.commit()
                return run_id
            finally:
                conn.close()

    def finalize_run(
        self,
        run_id: int,
        t1_ms: int,
        duration_s: float,
        fluence_end: float | None,
        classification: str,
        fluence_delta: float | None = None,
    ) -> None:
        with self._lock:
            conn = self._connect()
            try:
                conn.execute(
                    "UPDATE runs SET status=?, classification=?, t1_ms=?, duration_s=?, "
                    "fluence_end=?, fluence_delta=?, updated_ms=? WHERE id=?",
                    (
                        classification,
                        classification,
                        int(t1_ms),
                        float(duration_s),
                        fluence_end,
                        fluence_delta,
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
    ) -> int:
        ts = now_ms() if ts_ms is None else int(ts_ms)
        with self._lock:
            conn = self._connect()
            try:
                cur = conn.execute(
                    "INSERT INTO audit_logs(ts_ms, event, pv, value, detail, run_id) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (ts, event, pv, _encode_value(value), detail, run_id),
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

    # --- Step 3 API helpers -------------------------------------------
    def list_runs(self, limit: int = 200, category: str | None = None) -> list[dict]:
        condition = _RUN_FILTERS.get((category or "").strip().upper())
        sql = "SELECT * FROM runs"
        params: tuple = ()
        if condition:
            sql += " WHERE " + condition
        sql += " ORDER BY id DESC LIMIT ?"
        params = (int(limit),)
        with self._lock:
            conn = self._connect()
            try:
                return [dict(row) for row in conn.execute(sql, params)]
            finally:
                conn.close()

    def list_logs(self, limit: int = 200, category: str | None = None) -> list[dict]:
        categories = [
            item.strip().upper()
            for item in (category or "").split(",")
            if item.strip()
        ]
        sql = "SELECT * FROM audit_logs"
        params: list = []
        clauses = []
        for item in categories:
            keywords = _LOG_FILTERS.get(item)
            if not keywords:
                continue
            clauses.append(
                "(" + " OR ".join(
                    "(event LIKE ? OR detail LIKE ? OR pv LIKE ?)" for _ in keywords
                ) + ")"
            )
            for keyword in keywords:
                like = "%" + keyword + "%"
                params.extend([like, like, like])
        if clauses:
            sql += " WHERE " + " OR ".join(clauses)
        sql += " ORDER BY id DESC LIMIT ?"
        params.append(int(limit))
        with self._lock:
            conn = self._connect()
            try:
                return [dict(row) for row in conn.execute(sql, tuple(params))]
            finally:
                conn.close()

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

    def bump_pending_sample(self, ts_ms: int | None = None) -> tuple[str, int | None]:
        ts = now_ms() if ts_ms is None else int(ts_ms)
        with self._lock:
            conn = self._connect()
            try:
                current = self._setting(conn, "sample_no", DEFAULT_SAMPLE_NO) or DEFAULT_SAMPLE_NO
                new_value = increment_sample_no(current)
                conn.execute(
                    "INSERT INTO settings(key, value, updated_ms) VALUES ('sample_no', ?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value, "
                    "updated_ms=excluded.updated_ms",
                    (new_value, ts),
                )
                row = conn.execute(
                    "SELECT id FROM runs WHERE t0_ms IS NULL AND t1_ms IS NULL "
                    "ORDER BY id DESC LIMIT 1"
                ).fetchone()
                run_id = None
                if row is not None:
                    run_id = int(row["id"])
                    conn.execute(
                        "UPDATE runs SET sample_no=?, updated_ms=? WHERE id=?",
                        (new_value, ts, run_id),
                    )
                conn.commit()
                return new_value, run_id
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
        allowed = {"sample_no", "proposal_id", "operator"}
        clean = {key: str(value) for key, value in updates.items() if key in allowed}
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
                row = conn.execute(
                    "SELECT id FROM runs WHERE t0_ms IS NULL AND t1_ms IS NULL "
                    "ORDER BY id DESC LIMIT 1"
                ).fetchone()
                if row is not None:
                    run_id = int(row["id"])
                    if "sample_no" in clean:
                        conn.execute("UPDATE runs SET sample_no=?, updated_ms=? WHERE id=?",
                                     (clean["sample_no"], ts, run_id))
                    if "proposal_id" in clean:
                        conn.execute("UPDATE runs SET proposal_id=?, updated_ms=? WHERE id=?",
                                     (clean["proposal_id"], ts, run_id))
                conn.commit()
            finally:
                conn.close()
        return self.get_settings()

    def reset_logs(self, include_runs: bool = True) -> dict[str, int]:
        """清空联调日志；默认同时清掉未归档的联调 Run。"""
        with self._lock:
            conn = self._connect()
            try:
                removed_logs = conn.execute("DELETE FROM audit_logs").rowcount
                removed_runs = conn.execute("DELETE FROM runs").rowcount if include_runs else 0
                conn.execute("DELETE FROM sqlite_sequence WHERE name IN ('runs', 'audit_logs')")
                conn.commit()
                return {"logs": max(removed_logs, 0), "runs": max(removed_runs, 0)}
            finally:
                conn.close()


_RUN_FILTERS = {
    "SHUTTER": "(t0_ms IS NOT NULL OR t1_ms IS NOT NULL)",
    "DOOR": "(door_open_ms IS NOT NULL OR door_close_ms IS NOT NULL)",
    "DAQ": "run_no IS NOT NULL",
    "CONFIG": "gongkuang_raw IS NOT NULL",
    "INTERLOCK": "classification = '调试/未启流控'",
}

_LOG_FILTERS = {
    "SHUTTER": ["快门", "Shutter", "SHTR", "归档"],
    "DOOR": ["屏蔽门", "DOOR", "PPS"],
    "DAQ": ["Run号", "run_no", "流控", "DAQ"],
    "CONFIG": ["工况", "gongkuang", "配置", "设置"],
    "INTERLOCK": ["联锁", "闭锁", "INTERLOCK", "调试"],
}


__all__ = [
    "AnisDB",
    "DEFAULT_DB_PATH",
    "DEFAULT_SAMPLE_NO",
    "STATUS_BEAM_ON",
    "STATUS_DEBUG",
    "STATUS_FORMAL",
    "STATUS_SWAPPING",
    "STATUS_WAITING",
    "increment_sample_no",
    "now_ms",
]
