"""ANIS 认证基础工具：PBKDF2 密码哈希与 HS256 JWT。"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import secrets
import time

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
DOTENV_FILE = os.path.join(PROJECT_DIR, ".env")

PBKDF2_ALGORITHM = "pbkdf2_sha256"
PBKDF2_ITERATIONS = 260_000
JWT_ALGORITHM = "HS256"
DEFAULT_TOKEN_MINUTES = 480

ROLES = frozenset({"admin", "operator", "viewer"})
STATUSES = frozenset({"active", "disabled"})


class AuthError(Exception):
    """认证配置、Token 或凭证错误。"""


def load_env_file(path: str = DOTENV_FILE) -> None:
    """加载项目内 .env；只补齐尚未存在的环境变量。"""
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
    except (FileNotFoundError, OSError):
        return


def get_jwt_secret() -> str:
    load_env_file()
    secret = (os.getenv("JWT_SECRET") or os.getenv("ANIS_JWT_SECRET") or "").strip()
    if len(secret) < 32:
        raise AuthError("JWT_SECRET 未配置或长度不足 32 位")
    return secret


def get_token_minutes() -> int:
    load_env_file()
    raw = os.getenv("JWT_EXPIRES_MINUTES", str(DEFAULT_TOKEN_MINUTES))
    try:
        minutes = int(str(raw).strip())
    except (TypeError, ValueError):
        minutes = DEFAULT_TOKEN_MINUTES
    return max(1, min(minutes, 10080))


def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(data: str) -> bytes:
    padding = "=" * (-len(data) % 4)
    return base64.urlsafe_b64decode((data + padding).encode("ascii"))


def hash_password(password: str) -> str:
    if not password:
        raise ValueError("密码不能为空")
    salt = secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac(
        "sha256", password.encode("utf-8"), salt, PBKDF2_ITERATIONS
    )
    return "%s$%d$%s$%s" % (
        PBKDF2_ALGORITHM,
        PBKDF2_ITERATIONS,
        _b64url_encode(salt),
        _b64url_encode(digest),
    )


def verify_password(password: str, encoded: str | None) -> bool:
    if not password or not encoded:
        return False
    try:
        algorithm, iterations_text, salt_text, digest_text = encoded.split("$", 3)
        if algorithm != PBKDF2_ALGORITHM:
            return False
        iterations = int(iterations_text)
        salt = _b64url_decode(salt_text)
        expected = _b64url_decode(digest_text)
    except (TypeError, ValueError):
        return False
    actual = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, iterations)
    return hmac.compare_digest(actual, expected)


def create_access_token(
    user_id: int,
    username: str,
    role: str,
    secret: str | None = None,
    expires_minutes: int | None = None,
) -> str:
    signing_secret = secret or get_jwt_secret()
    now = int(time.time())
    minutes = expires_minutes if expires_minutes is not None else get_token_minutes()
    expires_seconds = int(minutes) * 60
    if expires_minutes is None:
        expires_seconds = max(60, expires_seconds)
    else:
        expires_seconds = max(1, expires_seconds) if expires_seconds > 0 else expires_seconds
    header = {"alg": JWT_ALGORITHM, "typ": "JWT"}
    payload = {
        "sub": str(user_id),
        "username": username,
        "role": role,
        "iat": now,
        "exp": now + expires_seconds,
    }
    header_text = _b64url_encode(
        json.dumps(header, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    )
    payload_text = _b64url_encode(
        json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    )
    signing_input = "%s.%s" % (header_text, payload_text)
    signature = hmac.new(
        signing_secret.encode("utf-8"), signing_input.encode("ascii"), hashlib.sha256
    ).digest()
    return "%s.%s" % (signing_input, _b64url_encode(signature))


def decode_access_token(token: str, secret: str | None = None) -> dict:
    signing_secret = secret or get_jwt_secret()
    if not token or not isinstance(token, str):
        raise AuthError("Token 不能为空")
    parts = token.strip().split(".")
    if len(parts) != 3:
        raise AuthError("Token 格式错误")
    header_text, payload_text, signature_text = parts
    signing_input = "%s.%s" % (header_text, payload_text)
    try:
        header = json.loads(_b64url_decode(header_text).decode("utf-8"))
        payload = json.loads(_b64url_decode(payload_text).decode("utf-8"))
        signature = _b64url_decode(signature_text)
    except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise AuthError("Token 内容无法解析") from exc
    if header.get("alg") != JWT_ALGORITHM:
        raise AuthError("Token 签名算法不受支持")
    expected = hmac.new(
        signing_secret.encode("utf-8"), signing_input.encode("ascii"), hashlib.sha256
    ).digest()
    if not hmac.compare_digest(signature, expected):
        raise AuthError("Token 签名校验失败")
    try:
        expires_at = int(payload.get("exp", 0))
    except (TypeError, ValueError) as exc:
        raise AuthError("Token 有效期字段无效") from exc
    if expires_at <= int(time.time()):
        raise AuthError("Token 已过期")
    if not str(payload.get("sub") or "").strip():
        raise AuthError("Token 缺少用户标识")
    return payload
