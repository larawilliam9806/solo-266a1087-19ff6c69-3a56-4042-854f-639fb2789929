"""补送编排：首连接整批上报 -> 回执/GOAWAY 判定 -> 预算装箱 -> 新连接补送。"""

from __future__ import annotations

import json
import logging
import os
import uuid
from typing import Any

from .admin_client import AdminAPIError, admin_post
from .core import (
    MAX_INITIAL_BATCH_BYTES,
    REASON_RECEIPT,
    STATUS_ACKNOWLEDGED,
    STATUS_BUDGET_DEFERRED,
    STATUS_LABELS_ZH,
    STATUS_PENDING,
    STATUS_RESEND_FAILED,
    STATUS_RESENT,
    build_arm_payload,
    classify_unconfirmed,
    client_stream_id,
    pack_by_budget,
    utf8_bytes,
    validate_initial_batch,
)
from .h2_session import ConnectionOutcome, H2ClientSession, StreamReceipt
from .models import RelayRequest

log = logging.getLogger("relay.orchestrator")

DEFAULT_OLD_H2 = "http://gateway-old:8443"
DEFAULT_NEW_H2 = "http://gateway-new:8443"
DEFAULT_OLD_ADMIN = "http://gateway-old:8444"
DEFAULT_NEW_ADMIN = "http://gateway-new:8444"


class RelayValidationError(ValueError):
    """请求不满足协议约束（如批次超 32 KiB）。"""


class RelayUpstreamError(RuntimeError):
    """与网关/管理端通信失败。"""


def _env_or(key: str, default: str) -> str:
    return os.environ.get(key, default)


def _extract_receipt(receipt: StreamReceipt | None) -> dict[str, Any] | None:
    if receipt is None or not receipt.data:
        return None
    try:
        parsed = json.loads(bytes(receipt.data).decode("utf-8"))
        return parsed if isinstance(parsed, dict) else {"raw": parsed}
    except (UnicodeDecodeError, json.JSONDecodeError):
        return {"raw_text": bytes(receipt.data).decode("utf-8", errors="replace")}


def _connection_summary(target: str, outcome: ConnectionOutcome | None,
                        confirmed_sids: set[int]) -> dict[str, Any]:
    if outcome is None:
        return {"target": target, "opened": False}
    return {
        "target": target,
        "opened": True,
        "goaway_received": outcome.goaway_received,
        "goaway_last_stream_id": outcome.goaway_last_stream_id,
        "goaway_error_code": outcome.goaway_error_code,
        "goaway_debug": outcome.goaway_additional_data,
        "disconnect_reason": outcome.disconnect_reason,
        "receipted_stream_ids": outcome.receipted_stream_ids(),
        "unconfirmed_stream_ids": sorted(
            sid for sid in outcome.receipts if sid not in confirmed_sids
        ),
    }


def run_relay(req: RelayRequest) -> dict[str, Any]:
    old_h2 = req.old_h2_url or _env_or("OLD_H2_URL", DEFAULT_OLD_H2)
    new_h2 = req.new_h2_url or _env_or("NEW_H2_URL", DEFAULT_NEW_H2)
    old_admin = req.old_admin_url or _env_or("OLD_ADMIN_URL", DEFAULT_OLD_ADMIN)
    new_admin = req.new_admin_url or _env_or("NEW_ADMIN_URL", DEFAULT_NEW_ADMIN)

    batch_id = req.batch_id or f"batch-{uuid.uuid4().hex[:12]}"

    # ---- 0. 约束校验：首批正文合计 <= 32 KiB，item_id 唯一 ----
    try:
        initial_bytes = validate_initial_batch(req.items)
    except ValueError as exc:
        raise RelayValidationError(str(exc)) from exc
    if initial_bytes > MAX_INITIAL_BATCH_BYTES:  # 理论上 validate 已覆盖
        raise RelayValidationError(
            f"首批正文合计 {initial_bytes} > {MAX_INITIAL_BATCH_BYTES}"
        )

    # ---- 1. 编排旧网关故障（扣回执+GOAWAY / 直接断开 / 正常）----
    arm_info: dict[str, Any] | None = None
    if req.arm_old_gateway:
        arm_payload = build_arm_payload(req.scenario, len(req.items))
        try:
            arm_info = admin_post(old_admin, "/admin/fault/arm", arm_payload)
        except AdminAPIError as exc:
            raise RelayUpstreamError(f"武装旧网关故障失败: {exc}") from exc
        log.info("armed old gateway: %s", arm_payload)

    # ---- 2. 首批：所有 item 走同一条 HTTP/2 连接 ----
    old_outcome: ConnectionOutcome | None = None
    old_session = H2ClientSession(old_h2)
    try:
        try:
            old_session.connect()
        except OSError as exc:
            raise RelayUpstreamError(f"无法连接旧网关 h2 {old_h2}: {exc!r}") from exc
        stream_ids = [client_stream_id(i) for i in range(len(req.items))]
        for i, item in enumerate(req.items):
            old_session.send_report(
                stream_ids[i],
                item.body.encode("utf-8"),
                item_id=item.item_id,
                batch_id=batch_id,
                content_type=item.content_type,
            )
        old_outcome = old_session.read_batch(stream_ids, max_seconds=20.0)
    finally:
        old_session.close()

    assert old_outcome is not None

    # ---- 3. 逐项判定 ----
    items_out: list[dict[str, Any]] = []
    confirmed_sids: set[int] = set()
    for i, item in enumerate(req.items):
        sid = client_stream_id(i)
        body_bytes = utf8_bytes(item.body)
        rec = old_outcome.receipts.get(sid)
        receipt_obj = _extract_receipt(rec)
        has_receipt = bool(
            rec is not None
            and rec.status is not None
            and 200 <= rec.status < 300
            and rec.ended
        )
        entry: dict[str, Any] = {
            "item_id": item.item_id,
            "index": i,
            "body_bytes": body_bytes,
            "content_type": item.content_type,
            "original_stream_id": sid,
            "status": None,
            "status_zh": None,
            "classification_reason": None,
            "receipt": None,
            "resend": None,
            "defer_reason": None,
            "error": None,
            "_eligible": False,
            "_body": item.body.encode("utf-8"),
        }
        if has_receipt:
            confirmed_sids.add(sid)
            entry["status"] = STATUS_ACKNOWLEDGED
            entry["status_zh"] = STATUS_LABELS_ZH[STATUS_ACKNOWLEDGED]
            entry["classification_reason"] = REASON_RECEIPT
            entry["receipt"] = {
                "http_status": rec.status,
                "body": receipt_obj,
            }
        else:
            resendable, reason = classify_unconfirmed(
                sid, old_outcome.goaway_last_stream_id
            )
            entry["classification_reason"] = reason
            if resendable:
                # 流号 > GOAWAY 最后流号：协议上旧网关未处理，可安全补送；
                # 能否实际送出还要看调用方预算。
                entry["_eligible"] = True
            else:
                entry["status"] = STATUS_PENDING
                entry["status_zh"] = STATUS_LABELS_ZH[STATUS_PENDING]
        items_out.append(entry)

    # ---- 4. 调用方正文预算装箱（仅对可安全补送项）----
    eligible = [e for e in items_out if e["_eligible"]]
    pack = pack_by_budget(
        [e["body_bytes"] for e in eligible],
        req.budget_bytes,
        policy=req.budget_policy,
    )
    selected = [eligible[i] for i in pack.selected_indexes]
    deferred = [eligible[i] for i in pack.deferred_indexes]

    for cand_pos, e in zip(pack.deferred_indexes, deferred):
        e["status"] = STATUS_BUDGET_DEFERRED
        e["status_zh"] = STATUS_LABELS_ZH[STATUS_BUDGET_DEFERRED]
        e["defer_reason"] = "body_exceeds_remaining_budget"
        e["remaining_budget_at_check"] = pack.check_remaining[cand_pos]

    # ---- 5. 能装下的项走【新连接】补送（仍复用同一条新连接、不同流号）----
    new_outcome: ConnectionOutcome | None = None
    new_phase_error: str | None = None
    resend_attempted_bytes = sum(e["body_bytes"] for e in selected)
    if selected:
        new_session = H2ClientSession(new_h2)
        try:
            try:
                new_session.connect()
            except OSError as exc:
                new_phase_error = f"new connection connect failed: {exc!r}"
            if new_phase_error is None:
                new_sids: list[int] = []
                try:
                    for j, e in enumerate(selected):
                        nsid = client_stream_id(j)
                        e["resend_stream_id"] = nsid
                        new_sids.append(nsid)
                        new_session.send_report(
                            nsid,
                            e["_body"],
                            item_id=e["item_id"],
                            batch_id=batch_id,
                            content_type=e["content_type"],
                            extra_headers=[
                                ("x-resend-of-stream", str(e["original_stream_id"])),
                                ("x-resend-batch-id", f"{batch_id}-resend"),
                            ],
                        )
                    new_outcome = new_session.read_batch(new_sids, max_seconds=20.0)
                except Exception as exc:  # h2/ socket 异常：逐项落为补送失败
                    new_phase_error = f"new connection send/read failed: {exc!r}"
        finally:
            new_session.close()

        for e in selected:
            nsid = e.get("resend_stream_id")
            rec = new_outcome.receipts.get(nsid) if new_outcome is not None else None
            ok = bool(
                rec is not None
                and rec.status is not None
                and 200 <= rec.status < 300
                and rec.ended
            )
            if ok:
                e["status"] = STATUS_RESENT
                e["status_zh"] = STATUS_LABELS_ZH[STATUS_RESENT]
                e["resend"] = {
                    "stream_id": nsid,
                    "body_bytes": e["body_bytes"],
                    "receipt_http_status": rec.status,
                    "receipt": _extract_receipt(rec),
                }
            else:
                e["status"] = STATUS_RESEND_FAILED
                e["status_zh"] = STATUS_LABELS_ZH[STATUS_RESEND_FAILED]
                if new_phase_error:
                    e["error"] = new_phase_error
                elif rec is not None and rec.error:
                    e["error"] = rec.error
                elif new_outcome is not None:
                    e["error"] = (
                        f"no receipt on new connection "
                        f"(disconnect={new_outcome.disconnect_reason}, "
                        f"detail={new_outcome.disconnect_detail})"
                    )
                else:
                    e["error"] = "no receipt from new gateway"

    resend_body_bytes = sum(
        e["body_bytes"] for e in items_out if e["status"] == STATUS_RESENT
    )
    new_confirmed_sids = {
        e["resend_stream_id"]
        for e in items_out
        if e["status"] == STATUS_RESENT and e.get("resend_stream_id") is not None
    }
    if not selected:
        new_conn_summary: dict[str, Any] = {
            "target": new_h2,
            "opened": False,
            "reason": "no_resendable_items",
        }
    elif new_outcome is not None:
        new_conn_summary = _connection_summary(
            new_h2, new_outcome, new_confirmed_sids
        )
        if new_phase_error:
            new_conn_summary["phase_error"] = new_phase_error
    else:
        new_conn_summary = {
            "target": new_h2,
            "opened": False,
            "error": new_phase_error,
        }

    # ---- 6. 组装对外响应（剥离内部字段）----
    public_items = [_public_item(e) for e in items_out]
    status_counts = {
        STATUS_ACKNOWLEDGED: 0,
        STATUS_PENDING: 0,
        STATUS_RESENT: 0,
        STATUS_BUDGET_DEFERRED: 0,
        STATUS_RESEND_FAILED: 0,
    }
    for e in items_out:
        status_counts[e["status"]] += 1

    deferred_for_ci = [
        {
            "item_id": e["item_id"],
            "original_stream_id": e["original_stream_id"],
            "body_bytes": e["body_bytes"],
            "reason": e["defer_reason"],
            "remaining_budget_at_check": e.get("remaining_budget_at_check"),
        }
        for e in items_out
        if e["status"] == STATUS_BUDGET_DEFERRED
    ]
    pending_check = [
        {
            "item_id": e["item_id"],
            "original_stream_id": e["original_stream_id"],
            "body_bytes": e["body_bytes"],
            "reason": e["classification_reason"],
        }
        for e in items_out
        if e["status"] == STATUS_PENDING
    ]

    next_actions: list[str] = []
    if pending_check:
        next_actions.append(
            "存在待核对项：不要自动补送；请用 "
            f"GET {old_admin}/admin/ledger?batch_id={batch_id} 查询旧网关入账记录后人工/CI 对账。"
        )
    if deferred_for_ci:
        next_actions.append(
            "存在预算装不下的项：请 CI 按 deferred_for_ci 清单提高 budget_bytes 或分批补交。"
        )
    if status_counts[STATUS_RESEND_FAILED]:
        next_actions.append("存在补送失败项：检查新网关后重试（可按原 item_id 幂等核对账本）。")
    if not next_actions:
        next_actions.append("全部项已收到回执或已成功补送，本批次闭环。")

    return {
        "ok": True,
        "batch_id": batch_id,
        "scenario": req.scenario.mode,
        "arm_info": arm_info,
        "limits": {
            "initial_batch_max_bytes": MAX_INITIAL_BATCH_BYTES,
            "initial_batch_bytes": initial_bytes,
        },
        "budget": {
            "budget_bytes": req.budget_bytes,
            "budget_policy": req.budget_policy,
            "policy_description": (
                "greedy_skip: 按原流号顺序逐项尝试，装不下的单列并继续尝试后续项"
                if req.budget_policy == "greedy_skip"
                else "strict_prefix: 首个装不下的项及其后候选全部列入待补交"
            ),
            "candidate_bytes": sum(e["body_bytes"] for e in eligible),
            "selected_count": len(selected),
            "deferred_count": len(deferred),
            "packed_used_bytes": pack.used_bytes,
            "remaining_bytes": pack.remaining_bytes,
        },
        # 任务要求的两个关键数字之一：实际补送正文字节数（以新连接回执确认为准）
        "resend_body_bytes": resend_body_bytes,
        "resend_attempted_body_bytes": resend_attempted_bytes,
        "old_connection": _connection_summary(old_h2, old_outcome, confirmed_sids),
        "new_connection": new_conn_summary,
        "items": public_items,
        "status_counts": status_counts,
        "pending_verification": pending_check,
        "deferred_for_ci": deferred_for_ci,
        "next_actions": next_actions,
    }


def _public_item(e: dict[str, Any]) -> dict[str, Any]:
    return {
        "item_id": e["item_id"],
        "index": e["index"],
        "body_bytes": e["body_bytes"],
        "content_type": e["content_type"],
        "original_stream_id": e["original_stream_id"],
        "status": e["status"],
        "status_zh": e["status_zh"],
        "classification_reason": e["classification_reason"],
        "receipt": e["receipt"],
        "resend": e["resend"],
        "defer_reason": e["defer_reason"],
        "remaining_budget_at_check": e.get("remaining_budget_at_check"),
        "error": e["error"],
    }
