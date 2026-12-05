"""联调 API 的请求/响应模型。"""

from __future__ import annotations

from typing import Literal, Optional

from pydantic import BaseModel, Field

MAX_INITIAL_BATCH_BYTES = 32 * 1024  # 32 KiB
MAX_ITEMS = 50


class ItemIn(BaseModel):
    item_id: str = Field(min_length=1, max_length=128, description="CI 构建项唯一标识")
    body: str = Field(
        min_length=0,
        description="上报正文（UTF-8 文本；字节数按 UTF-8 编码计算）",
    )
    content_type: str = Field(default="application/json", max_length=128)


class ScenarioSpec(BaseModel):
    """对旧网关的故障编排。run 接口会先调用旧网关管理接口 arm。"""

    mode: Literal["hold_goaway", "disconnect", "normal"] = Field(
        default="hold_goaway",
        description=(
            "hold_goaway=扣回执后发 GOAWAY 再断连；disconnect=直接断开无 GOAWAY；"
            "normal=旧网关正常收件（用于对照）"
        ),
    )
    goaway_last_index: Optional[int] = Field(
        default=None,
        ge=0,
        description="hold_goaway：GOAWAY 最后流号对应第几个 item（0 基）；默认中间位置",
    )
    drop_after_index: Optional[int] = Field(
        default=None,
        ge=0,
        description="disconnect：受理到第几个 item（0 基）后直接断开；默认第 2 个",
    )


class RelayRequest(BaseModel):
    batch_id: Optional[str] = Field(default=None, max_length=128)
    items: list[ItemIn] = Field(min_length=1, max_length=MAX_ITEMS)
    budget_bytes: int = Field(
        ge=0,
        le=10 * 1024 * 1024,
        description="调用方设定的补送正文字节预算（仅计正文 UTF-8 字节）",
    )
    budget_policy: Literal["greedy_skip", "strict_prefix"] = Field(
        default="greedy_skip",
        description=(
            "greedy_skip=按原流号顺序逐项尝试，装不下的单列并继续尝试后面更小的项"
            "（默认，对应‘能装下的继续送’）；strict_prefix=一旦某项装不下，"
            "其后候选全部列入待补交"
        ),
    )
    scenario: ScenarioSpec = Field(default_factory=ScenarioSpec)
    arm_old_gateway: bool = Field(
        default=True,
        description="是否在跑批前自动调用旧网关 /admin/fault/arm；"
        "若故障已由外部设置可传 false",
    )
    old_h2_url: Optional[str] = None
    new_h2_url: Optional[str] = None
    old_admin_url: Optional[str] = None
    new_admin_url: Optional[str] = None


class DemoRequest(BaseModel):
    budget_bytes: int = Field(default=1200, ge=0, le=10 * 1024 * 1024)
    scenario: Literal["hold_goaway", "disconnect", "normal"] = "hold_goaway"
    goaway_last_index: Optional[int] = 2
    drop_after_index: Optional[int] = 1
    batch_id: Optional[str] = None
