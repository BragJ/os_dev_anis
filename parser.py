"""综合工况串解析器。

示例：``I4II1,-0.11KW,FC:0cm,0W;TF:0cm;M:On``
- 开头编码 ``I4II1`` -> 孔道组合 ``4, 1``
- 功率 ``-0.11KW`` -> ``power_kw=-0.11``
- 保留 FC、TF、M 原字段与整条原始字符串

解析失败时返回 ok=False 的结果，绝不向调用方抛异常。
"""

from __future__ import annotations

import re
from dataclasses import dataclass

_CODE_RE = re.compile(r"^I+\d+(?:I+\d+)*$")
_CHANNEL_RE = re.compile(r"I+(\d+)")
_POWER_RE = re.compile(r"([-+]?\d+(?:\.\d+)?)\s*kW", re.IGNORECASE)
_FIELD_RES = {
    "FC": re.compile(r"(?:^|[;,])\s*FC:([^;]*)", re.IGNORECASE),
    "TF": re.compile(r"(?:^|[;,])\s*TF:([^;]*)", re.IGNORECASE),
    "M": re.compile(r"(?:^|[;,])\s*M:([^;]*)", re.IGNORECASE),
}


@dataclass(frozen=True)
class Gongkuang:
    raw: str
    code: str | None = None
    channels: tuple[int, ...] = ()
    channel_combo: str | None = None
    power_kw: float | None = None
    fc: str | None = None
    tf: str | None = None
    magnet: str | None = None
    ok: bool = False
    error: str | None = None

    def fingerprint(self) -> tuple:
        # 只比较离散构型：功率属于连续模拟量，其小数波动不应触发变更日志。
        parsed = (self.code, self.channels, self.fc, self.tf, self.magnet)
        return parsed if self.ok else (False, self.raw)

    @property
    def channel_label(self) -> str:
        """孔道编码的人类可读形式，如 I2II5 -> 2, 5。"""
        return self.channel_combo or (self.code or "--")

    def as_dict(self) -> dict:
        return {
            "raw": self.raw,
            "code": self.code,
            "channels": list(self.channels),
            "channel_combo": self.channel_combo,
            "power_kw": self.power_kw,
            "fc": self.fc,
            "tf": self.tf,
            "magnet": self.magnet,
            "ok": self.ok,
            "error": self.error,
        }


def parse_channels(code: str | None) -> tuple[int, ...]:
    if not code:
        return ()
    return tuple(int(item) for item in _CHANNEL_RE.findall(code))


def parse_gongkuang(raw) -> Gongkuang:
    """安全解析综合工况串；任何异常都降级为 ok=False。"""
    try:
        text = "" if raw is None else str(raw).strip()
        if len(text) >= 2 and text[0] == text[-1] and text[0] in "'\"":
            text = text[1:-1]
        if not text:
            return Gongkuang(raw=text, ok=False, error="empty")

        head = text.split(",", 1)[0].strip()
        code = head if _CODE_RE.match(head) else None
        channels = parse_channels(code)
        combo = ", ".join(str(item) for item in channels) if channels else None

        power_match = _POWER_RE.search(text)
        power_kw = float(power_match.group(1)) if power_match else None

        fields = {}
        for key, pattern in _FIELD_RES.items():
            found = pattern.search(text)
            fields[key] = found.group(1).strip() if found else None

        parsed = Gongkuang(
            raw=text,
            code=code,
            channels=channels,
            channel_combo=combo,
            power_kw=power_kw,
            fc=fields["FC"],
            tf=fields["TF"],
            magnet=fields["M"],
            ok=bool(code or power_match or any(value is not None for value in fields.values())),
        )
        if not parsed.ok:
            return Gongkuang(raw=text, ok=False, error="unrecognized format")
        return parsed
    except Exception as exc:  # noqa: BLE001 - 明确要求异常格式安全降级
        return Gongkuang(raw=str(raw), ok=False, error="%s: %s" % (type(exc).__name__, exc))


__all__ = ["Gongkuang", "parse_channels", "parse_gongkuang"]
