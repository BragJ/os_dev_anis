"""统一加载 /data/dev_anis/epics.env，并在导入 epics 前完成环境注入。

调用方只需 ``from epics_env import epics, ReadOnlyPVClient``，无需在外部
终端手动 source。环境文件中的 ``${VAR}`` 会按 shell 语义展开。

本模块只做读取与动态库加载，不写入 EPICS 环境之外的任何文件。
"""

from __future__ import annotations

import ctypes
import glob
import os
import re

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
EPICS_ENV_FILE = os.path.join(PROJECT_DIR, "epics.env")

_EXPORT_RE = re.compile(r"^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)=(.*)$")
_VAR_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}|\$([A-Za-z_][A-Za-z0-9_]*)")


def _expand(value: str, scope: dict[str, str]) -> str:
    def replace(match: re.Match[str]) -> str:
        name = match.group(1) or match.group(2)
        return scope.get(name, os.environ.get(name, ""))

    return _VAR_RE.sub(replace, value)


def load_env_file(path: str = EPICS_ENV_FILE) -> dict[str, str]:
    """解析 epics.env，返回本次文件声明的变量（已展开）。"""
    scope = dict(os.environ)
    loaded: dict[str, str] = {}
    with open(path, encoding="utf-8") as handle:
        for raw_line in handle:
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue
            match = _EXPORT_RE.match(line)
            if match is None:
                continue
            key, value = match.group(1), match.group(2).strip()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
                value = value[1:-1]
            value = _expand(value, scope)
            scope[key] = value
            loaded[key] = value
    return loaded


def _preload_libcom(scope: dict[str, str]) -> None:
    base = scope.get("EPICS_BASE")
    arch = scope.get("EPICS_HOST_ARCH", "linux-x86_64")
    if not base:
        return
    lib_dir = os.path.join(base, "lib", arch)
    candidates = [os.path.join(lib_dir, "libCom.so")]
    candidates += sorted(glob.glob(os.path.join(lib_dir, "libCom.so.*")))
    for candidate in candidates:
        if os.path.isfile(candidate):
            ctypes.CDLL(candidate, mode=ctypes.RTLD_GLOBAL)
            return


def apply_epics_env(path: str = EPICS_ENV_FILE) -> dict[str, str]:
    """把 epics.env 注入当前进程，并让 libca 的 libCom 依赖可解析。"""
    loaded = load_env_file(path)
    os.environ.update(loaded)
    _preload_libcom({**os.environ, **loaded})
    return loaded


LOADED_ENV = apply_epics_env()

import epics  # noqa: E402  (必须先完成环境注入)


class ReadOnlyPVClient:
    """只读 PV 包装：对外仅提供 get() 与 add_callback() 两个方法。"""

    _PUBLIC_METHODS = frozenset({"get", "add_callback"})

    __slots__ = ("_pv", "_name")

    def __init__(self, pvname: str, connect_timeout: float = 0.0):
        self._name = str(pvname)
        self._pv = epics.PV(self._name, auto_monitor=True)
        if connect_timeout and not self._pv.connected:
            self._pv.wait_for_connection(timeout=connect_timeout)

    def __getattribute__(self, name):
        if name.startswith("_") or name in ReadOnlyPVClient._PUBLIC_METHODS:
            return object.__getattribute__(self, name)
        raise AttributeError(
            "ReadOnlyPVClient 仅公开 get()/add_callback()，禁止访问 %r" % name
        )

    def get(self, *args, **kwargs):
        return self._pv.get(*args, **kwargs)

    def add_callback(self, callback):
        return self._pv.add_callback(callback)


__all__ = [
    "EPICS_ENV_FILE",
    "LOADED_ENV",
    "ReadOnlyPVClient",
    "apply_epics_env",
    "epics",
    "load_env_file",
]
