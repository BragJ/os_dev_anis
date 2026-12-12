"""ANIS 有效束流时间：外部 MySQL 只读查询模块。

账号密码只从环境变量（或项目根目录 .env）读取，代码中不保存任何真实凭据：
    ANIS_PROTON_DB_HOST / ANIS_PROTON_DB_PORT / ANIS_PROTON_DB_NAME
    ANIS_PROTON_DB_TABLE / ANIS_PROTON_DB_USER / ANIS_PROTON_DB_PASSWORD
    ANIS_PROTON_DB_CONNECT_TIMEOUT / ANIS_PROTON_DB_READ_TIMEOUT

汇总口径固定为：
    SELECT COUNT(*),
           COALESCE(SUM(CAST(NULLIF(TRIM(Proton_Num_Per_Min), '') AS DECIMAL(20, 4))), 0)
    FROM T_Statistic
    WHERE Average_Power > 0 AND Second_User_UTC BETWEEN %s AND %s

本模块只执行 SELECT，不包含任何写库或 EPICS PV 操作。
"""

from __future__ import annotations

import math
import os
import re
from dataclasses import dataclass
from datetime import datetime, timezone

import pymysql

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
DOTENV_FILE = os.path.join(PROJECT_DIR, ".env")

_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9_]+$")
MAX_BATCH_ITEMS = 500


class ProtonDBError(Exception):
    """束流时间查询基类异常。"""

    status_code = 500


class ProtonDBValidationError(ProtonDBError):
    status_code = 400


class ProtonDBConfigError(ProtonDBError):
    status_code = 503


class ProtonDBUnavailableError(ProtonDBError):
    """连接失败、查询超时等外部依赖异常。"""

    status_code = 503

    def __init__(self, message: str, *, connection_lost: bool = False):
        super().__init__(message)
        self.connection_lost = connection_lost


def load_dotenv(path: str = DOTENV_FILE) -> None:
    """加载项目内 .env；只补齐尚未存在的环境变量，不覆盖外部注入值。"""
    try:
        with open(path, "r", encoding="utf-8") as handle:
            for raw_line in handle:
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, value = line.split("=", 1)
                key = key.strip()
                if key.startswith("export "):
                    key = key[7:].strip()
                value = value.strip().strip('"').strip("'")
                if key and key not in os.environ:
                    os.environ[key] = value
    except FileNotFoundError:
        return
    except OSError:
        return


def _env(name: str, default: str = "") -> str:
    value = os.getenv(name)
    if value is None or value == "":
        return default
    return value


def _env_int(name: str, default: int) -> int:
    raw = _env(name, str(default))
    try:
        return int(str(raw).strip())
    except (TypeError, ValueError) as exc:
        raise ProtonDBConfigError("环境变量 %s 必须是整数：%s" % (name, raw)) from exc


@dataclass(frozen=True)
class ProtonDBConfig:
    host: str
    port: int
    database: str
    table: str
    user: str
    password: str
    connect_timeout: int = 2
    read_timeout: int = 15
    charset: str = "utf8mb4"

    @classmethod
    def from_env(cls) -> "ProtonDBConfig":
        load_dotenv()
        config = cls(
            host=_env("ANIS_PROTON_DB_HOST", "10.1.29.105"),
            port=_env_int("ANIS_PROTON_DB_PORT", 3306),
            database=_env("ANIS_PROTON_DB_NAME", "1min_proton_new"),
            table=_env("ANIS_PROTON_DB_TABLE", "T_Statistic"),
            user=_env("ANIS_PROTON_DB_USER"),
            password=_env("ANIS_PROTON_DB_PASSWORD"),
            connect_timeout=_env_int("ANIS_PROTON_DB_CONNECT_TIMEOUT", 2),
            read_timeout=_env_int("ANIS_PROTON_DB_READ_TIMEOUT", 15),
            charset=_env("ANIS_PROTON_DB_CHARSET", "utf8mb4"),
        )
        config.validate()
        return config

    def validate(self) -> None:
        for label, value in (("database", self.database), ("table", self.table)):
            if not _IDENTIFIER_RE.match(value or ""):
                raise ProtonDBConfigError(
                    "MySQL %s 名称不合法（仅允许字母、数字、下划线）：%s" % (label, value)
                )
        if not 1 <= self.port <= 65535:
            raise ProtonDBConfigError("MySQL 端口超出范围：%s" % self.port)
        if self.connect_timeout <= 0 or self.read_timeout <= 0:
            raise ProtonDBConfigError("MySQL 连接/查询超时必须为正整数秒")

    def qualified_table(self) -> str:
        return "`%s`.`%s`" % (self.database, self.table)


def safe_float(value) -> float:
    """NULL、空串、非数字、NaN/Inf 一律按 0 处理。"""
    if value is None:
        return 0.0
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8", errors="ignore")
    text = str(value).strip().replace(",", "")
    if not text or text.lower() in {"nan", "none", "null", "n/a", "inf", "+inf", "-inf"}:
        return 0.0
    try:
        number = float(text)
    except (TypeError, ValueError):
        return 0.0
    if math.isnan(number) or math.isinf(number):
        return 0.0
    return number


def safe_int(value) -> int:
    return max(0, int(safe_float(value)))


class ProtonDBService:
    """每次查询独立连接，连接失败快速返回 503，不占用主服务线程。"""

    def __init__(self, config: ProtonDBConfig | None = None):
        self._config = config

    @property
    def config(self) -> ProtonDBConfig:
        if self._config is None:
            self._config = ProtonDBConfig.from_env()
        return self._config

    @staticmethod
    def _describe_error(prefix: str, exc: Exception) -> str:
        args = getattr(exc, "args", ())
        if len(args) >= 2:
            return "%s（错误码 %s：%s）" % (prefix, args[0], args[1])
        return "%s（%s）" % (prefix, str(exc))

    def _connect(self):
        config = self.config
        if not config.user:
            raise ProtonDBConfigError(
                "未配置 MySQL 只读账号：请在 /data/dev_anis/.env 设置 "
                "ANIS_PROTON_DB_USER / ANIS_PROTON_DB_PASSWORD"
            )
        try:
            return pymysql.connect(
                host=config.host,
                port=config.port,
                user=config.user,
                password=config.password or None,
                database=config.database,
                charset=config.charset,
                connect_timeout=config.connect_timeout,
                read_timeout=config.read_timeout,
                write_timeout=config.connect_timeout,
                autocommit=True,
            )
        except pymysql.MySQLError as exc:
            raise ProtonDBUnavailableError(
                self._describe_error("MySQL 连接失败", exc), connection_lost=True
            ) from exc

    @staticmethod
    def _parse_utc(value, field: str) -> tuple[datetime, str]:
        raw = str(value or "").strip()
        if not raw:
            raise ProtonDBValidationError("%s 不能为空" % field)
        text = raw.replace("/", "-")
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError as exc:
            raise ProtonDBValidationError(
                "%s 时间格式无效：%s（应为 YYYY-MM-DD HH:MM:SS）" % (field, raw)
            ) from exc
        if parsed.tzinfo is not None:
            parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
        return parsed, parsed.strftime("%Y-%m-%d %H:%M:%S")

    def _normalize_range(self, start, end) -> tuple[str, str]:
        start_dt, start_text = self._parse_utc(start, "start")
        end_dt, end_text = self._parse_utc(end, "end")
        if start_dt > end_dt:
            raise ProtonDBValidationError("start 不能晚于 end")
        return start_text, end_text

    def _fetch(self, conn, start_text: str, end_text: str) -> tuple[int, float]:
        sql = (
            "SELECT COUNT(*) AS sample_count, "
            "COALESCE(SUM(CAST(NULLIF(TRIM(`Proton_Num_Per_Min`), '') AS DECIMAL(20, 4))), 0) "
            "AS total_proton_num FROM %s WHERE `Average_Power` > 0 "
            "AND `Second_User_UTC` BETWEEN %%s AND %%s" % self.config.qualified_table()
        )
        try:
            with conn.cursor() as cursor:
                cursor.execute(sql, (start_text, end_text))
                row = cursor.fetchone()
        except (pymysql.err.OperationalError, pymysql.err.InterfaceError) as exc:
            raise ProtonDBUnavailableError(
                self._describe_error("MySQL 查询失败", exc), connection_lost=True
            ) from exc
        except pymysql.MySQLError as exc:
            raise ProtonDBError(self._describe_error("MySQL 查询失败", exc)) from exc
        if not row:
            return 0, 0.0
        return safe_int(row[0]), safe_float(row[1])

    @staticmethod
    def _close(conn) -> None:
        if conn is None:
            return
        try:
            conn.close()
        except Exception:  # noqa: BLE001 - 关闭失败不影响返回
            pass

    def query_range(self, start, end) -> dict:
        start_text, end_text = self._normalize_range(start, end)
        conn = self._connect()
        try:
            sample_count, total = self._fetch(conn, start_text, end_text)
        finally:
            self._close(conn)
        return {
            "start_utc": start_text,
            "end_utc": end_text,
            "sample_count": sample_count,
            "total_proton_num": round(total, 6),
        }

    def query_batch(self, items: list[dict]) -> dict:
        if not items:
            raise ProtonDBValidationError("items 不能为空")
        if len(items) > MAX_BATCH_ITEMS:
            raise ProtonDBValidationError("单批最多支持 %d 个时段" % MAX_BATCH_ITEMS)

        results: list[dict] = []
        total_sum = 0.0
        conn = None
        db_down = False

        try:
            for position, item in enumerate(items, start=1):
                row = item if isinstance(item, dict) else {}
                try:
                    index = int(row.get("index"))
                except (TypeError, ValueError):
                    index = position
                label = str(row.get("label") or "").strip() or ("时段 #%d" % index)

                if db_down:
                    results.append(
                        {
                            "index": index,
                            "label": label,
                            "sample_count": 0,
                            "total_proton_num": 0.0,
                            "status": "查询失败",
                            "error": "数据库暂不可用，本条已跳过",
                        }
                    )
                    continue

                try:
                    start_text, end_text = self._normalize_range(row.get("start"), row.get("end"))
                except ProtonDBValidationError as exc:
                    results.append(
                        {
                            "index": index,
                            "label": label,
                            "sample_count": 0,
                            "total_proton_num": 0.0,
                            "status": "时间格式错误",
                            "error": str(exc),
                        }
                    )
                    continue

                try:
                    if conn is None:
                        conn = self._connect()
                    sample_count, total = self._fetch(conn, start_text, end_text)
                except ProtonDBUnavailableError as exc:
                    self._close(conn)
                    conn = None
                    if not exc.connection_lost:
                        db_down = True
                        results.append(
                            {
                                "index": index,
                                "label": label,
                                "start_utc": start_text,
                                "end_utc": end_text,
                                "sample_count": 0,
                                "total_proton_num": 0.0,
                                "status": "查询失败",
                                "error": str(exc),
                            }
                        )
                        continue
                    try:
                        conn = self._connect()
                        sample_count, total = self._fetch(conn, start_text, end_text)
                    except ProtonDBError as retry_exc:
                        self._close(conn)
                        conn = None
                        db_down = True
                        results.append(
                            {
                                "index": index,
                                "label": label,
                                "start_utc": start_text,
                                "end_utc": end_text,
                                "sample_count": 0,
                                "total_proton_num": 0.0,
                                "status": "查询失败",
                                "error": str(retry_exc),
                            }
                        )
                        continue
                except ProtonDBError as exc:
                    db_down = True
                    results.append(
                        {
                            "index": index,
                            "label": label,
                            "start_utc": start_text,
                            "end_utc": end_text,
                            "sample_count": 0,
                            "total_proton_num": 0.0,
                            "status": "查询失败",
                            "error": str(exc),
                        }
                    )
                    continue

                total_sum += total
                results.append(
                    {
                        "index": index,
                        "label": label,
                        "start_utc": start_text,
                        "end_utc": end_text,
                        "sample_count": sample_count,
                        "total_proton_num": round(total, 6),
                        "status": "已完成",
                    }
                )
        finally:
            self._close(conn)

        return {"items": results, "total_sum": round(total_sum, 6)}
