"""与 IO 无关的判定/装箱纯逻辑，便于单元测试。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Sequence

from .models import MAX_INITIAL_BATCH_BYTES, ItemIn, ScenarioSpec

# 状态码（稳定契约，示例脚本/CI 可按字符串判断）
STATUS_ACKNOWLEDGED = "acknowledged"          # 已收到回执，结果保留
STATUS_PENDING = "pending_verification"      # 待核对
STATUS_RESENT = "resent"                     # 已走新连接补送并收到回执
STATUS_BUDGET_DEFERRED = "budget_deferred"   # 预算装不下，单列供 CI 补交
STATUS_RESEND_FAILED = "resend_failed"        # 补送已发送但未拿到回执/连接失败

# CI 连续批次（ci_batch）使用的状态码
STATUS_CI_SENT = "sent"                       # 已发送并拿到 2xx 入账回执
STATUS_CI_NOT_SENT = "not_sent"               # 探活/连接失败，本项未发送
STATUS_CI_PENDING = "pending_verification"    # 发送开始后断线，保留回执外的项待核对

# 批次级状态
BATCH_SENT = "sent"
BATCH_NOT_SENT = "not_sent"
BATCH_INTERRUPTED = "interrupted"

STATUS_LABELS_ZH = {
    STATUS_ACKNOWLEDGED: "已收到回执，结果保留",
    STATUS_PENDING: "待核对",
    STATUS_RESENT: "已按预算补送并收到新回执",
    STATUS_BUDGET_DEFERRED: "预算不足，单列供 CI 补交",
    STATUS_RESEND_FAILED: "补送失败，需 CI 重试/核对",
    STATUS_CI_SENT: "已发送并收到入账回执",
    STATUS_CI_NOT_SENT: "未发送（探活失败或连不上网关）",
}

REASON_RECEIPT = "receipt_received"
REASON_GOAWAY_ABOVE_LAST = "stream_above_goaway_last_stream_id"
REASON_NO_GOAWAY = "no_goaway_received"
REASON_STREAM_AT_OR_BELOW_LAST = "unconfirmed_stream_at_or_below_goaway_last"


def utf8_bytes(text: str) -> int:
    return len(text.encode("utf-8"))


def client_stream_id(index: int) -> int:
    """客户端发起的 HTTP/2 流号从 1 开始且为奇数，按发送顺序递增。"""
    return 2 * index + 1


def validate_initial_batch(items: Sequence[ItemIn]) -> int:
    total = sum(utf8_bytes(it.body) for it in items)
    if total > MAX_INITIAL_BATCH_BYTES:
        raise ValueError(
            f"首批上报正文合计 {total} 字节，超过 32 KiB "
            f"({MAX_INITIAL_BATCH_BYTES} 字节) 上限"
        )
    ids = [it.item_id for it in items]
    if len(set(ids)) != len(ids):
        raise ValueError("items 中 item_id 必须唯一")
    return total


def build_arm_payload(scenario: ScenarioSpec, n_items: int) -> dict[str, Any]:
    """把场景参数翻译成网关 /admin/fault/arm 的请求体。"""
    payload: dict[str, Any] = {"mode": scenario.mode}
    if scenario.mode == "hold_goaway":
        idx = scenario.goaway_last_index
        if idx is None:
            # 默认在批次中部断开：5 项时落在第 2 个索引（流号 5）。
            idx = max(0, n_items // 2 - 1)
        if idx >= n_items:
            raise ValueError(
                f"goaway_last_index={idx} 超出 items 范围 0..{n_items - 1}"
            )
        payload["goaway_last_stream_id"] = client_stream_id(idx)
    elif scenario.mode == "disconnect":
        idx = scenario.drop_after_index
        if idx is None:
            idx = min(1, n_items - 1)  # 默认受理前 2 项后断开
        if idx >= n_items:
            raise ValueError(
                f"drop_after_index={idx} 超出 items 范围 0..{n_items - 1}"
            )
        payload["drop_after_stream_id"] = client_stream_id(idx)
    return payload


@dataclass
class PackResult:
    selected_indexes: list[int]   # 可装下、应在新连接补送的候选下标（按原流序）
    deferred_indexes: list[int]   # 装不下、单列供 CI 补交
    used_bytes: int
    remaining_bytes: int
    # 与候选序列对齐：每个候选尝试前的剩余预算
    check_remaining: list[int] = field(default_factory=list)


def pack_by_budget(
    candidate_bytes: Sequence[int],
    budget_bytes: int,
    policy: str = "greedy_skip",
) -> PackResult:
    """按原流号顺序做预算装箱。

    - ``greedy_skip``（默认）：逐项检查正文是否 <= 剩余预算；装下就送并扣减
      预算；装不下则记入 deferred 并继续尝试后面的项（“能装下的继续送”）。
    - ``strict_prefix``：一旦某项装不下，该项及其后所有候选都记入 deferred，
      即只补送原流序上的一个连续前缀。
    """
    if budget_bytes < 0:
        raise ValueError("budget_bytes 不能为负")
    if policy not in ("greedy_skip", "strict_prefix"):
        raise ValueError(f"未知 budget_policy: {policy!r}")
    remaining = budget_bytes
    selected: list[int] = []
    deferred: list[int] = []
    check_remaining: list[int] = []
    used = 0
    for idx, nbytes in enumerate(candidate_bytes):
        check_remaining.append(remaining)
        if nbytes <= remaining:
            selected.append(idx)
            remaining -= nbytes
            used += nbytes
        else:
            deferred.append(idx)
            if policy == "strict_prefix":
                deferred.extend(range(idx + 1, len(candidate_bytes)))
                # 后续项未实际检查，其检查点剩余预算保持当前值
                check_remaining.extend([remaining] * (len(candidate_bytes) - idx - 1))
                break
    return PackResult(
        selected_indexes=selected,
        deferred_indexes=deferred,
        used_bytes=used,
        remaining_bytes=remaining,
        check_remaining=check_remaining,
    )


def classify_unconfirmed(
    original_stream_id: int,
    goaway_last_stream_id: int | None,
) -> tuple[bool, str]:
    """对“未收到回执”的流做安全判定，返回 (是否可安全补送, 原因码)。

    只有流号严格大于 GOAWAY 最后流号才可补送；否则必须列为待核对。
    没收到 GOAWAY 时全部待核对。
    """
    if goaway_last_stream_id is None:
        return False, REASON_NO_GOAWAY
    if original_stream_id > goaway_last_stream_id:
        return True, REASON_GOAWAY_ABOVE_LAST
    return False, REASON_STREAM_AT_OR_BELOW_LAST
