"""网关故障注入状态（由 FastAPI 管理接口设置，h2 连接线程读取）。

三种模式：
- normal       正常受理并立即回回执；
- hold_goaway 受理入账但扣住所有回执，处理到 goaway_last_stream_id 对应
               流后发 GOAWAY(last_stream_id=...) 并断开；
- disconnect    受理入账到 drop_after_stream_id 对应流后直接硬断开，不发 GOAWAY。
"""

from __future__ import annotations

import threading
from dataclasses import asdict, dataclass
from typing import Any, Literal

Mode = Literal["normal", "hold_goaway", "disconnect"]


@dataclass
class FaultConfig:
    mode: Mode = "normal"
    goaway_last_stream_id: int | None = None
    drop_after_stream_id: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class FaultState:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._cfg = FaultConfig()

    def get(self) -> dict[str, Any]:
        with self._lock:
            return self._cfg.to_dict()

    def arm(
        self,
        *,
        mode: str = "normal",
        goaway_last_stream_id: int | None = None,
        drop_after_stream_id: int | None = None,
    ) -> dict[str, Any]:
        if mode not in ("normal", "hold_goaway", "disconnect"):
            raise ValueError(f"unknown fault mode: {mode!r}")
        with self._lock:
            self._cfg = FaultConfig(
                mode=mode,
                goaway_last_stream_id=goaway_last_stream_id,
                drop_after_stream_id=drop_after_stream_id,
            )
            return self._cfg.to_dict()

    def reset(self) -> dict[str, Any]:
        with self._lock:
            self._cfg = FaultConfig()
            return self._cfg.to_dict()
