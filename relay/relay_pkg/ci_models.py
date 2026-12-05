"""CI 连续批次上报的请求/响应模型。"""

from __future__ import annotations

import os
from typing import Optional

from pydantic import BaseModel, Field

from .models import ItemIn, MAX_ITEMS

# 探活等待时限 / PING ACK 有效期的默认值与取值范围（秒）。
DEFAULT_PROBE_TIMEOUT_SECONDS = float(
    os.environ.get("CI_PROBE_TIMEOUT_SECONDS", "3.0")
)
DEFAULT_ACK_TTL_SECONDS = float(
    os.environ.get("CI_PING_ACK_TTL_SECONDS", "30.0")
)
MIN_TIMEOUT_SECONDS = 0.05
MAX_TIMEOUT_SECONDS = 60.0
MAX_ACK_TTL_SECONDS = 3600.0


class CIBatchRequest(BaseModel):
    """CI 一次提交一批构建结果（正文合计 ≤ 32 KiB），批次间复用连接。"""

    batch_id: Optional[str] = Field(default=None, max_length=128)
    items: list[ItemIn] = Field(min_length=1, max_length=MAX_ITEMS)
    # 目标固定为新网关；允许逐请求覆盖，便于联调/故障演练。
    target_h2_url: Optional[str] = Field(
        default=None,
        description="上报目标 h2c 地址；缺省走 NEW_H2_URL（新网关）",
    )
    probe_timeout_seconds: float = Field(
        default=DEFAULT_PROBE_TIMEOUT_SECONDS,
        ge=MIN_TIMEOUT_SECONDS,
        le=MAX_TIMEOUT_SECONDS,
        description="等待探活 PING ACK 的时限（秒），可配置",
    )
    ping_ack_ttl_seconds: float = Field(
        default=DEFAULT_ACK_TTL_SECONDS,
        ge=0,
        le=MAX_ACK_TTL_SECONDS,
        description="复用连接所要求的 PING ACK 有效期（秒）；0 表示每次都重新探活",
    )
