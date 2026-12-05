"""CI 连续批次上报编排。

规则（对应需求）：
1. 每次调用提交一批报告，正文合计 ≤ 32 KiB（请求模型/校验复用首批约束）。
2. 连续批次沿同一条到新网关的 h2 连接依次发送，流号在连接内单调递增
   （1, 3, 5, …，跨批次不重置），响应返回每项实际流号。
3. 复用前确认连接存在“匹配且仍有效”的 PING ACK：
   - ACK 在 ping_ack_ttl_seconds 有效期内 -> 直接复用，不等待探活；
   - 否则发送 PING 并在 probe_timeout_seconds 内等待 opaque data 匹配的 ACK；
   - 探活失败 -> 摘除旧连接并新建一条再探活；仍连不上/探活失败 ->
     本批全部项标记 not_sent（未发送），本批不进入发送阶段。
4. 本批开始发送后断线：已经拿到的 2xx 回执保留（sent），其余项一律
   pending_verification（待核对），本批不再重发，连接被摘除。
5. 响应包含：所用连接编号、本批是否等过探活、逐项回执状态与实际流号。
"""

from __future__ import annotations

import json
import logging
import os
import uuid
from typing import Any

from .ci_models import CIBatchRequest
from .connection_pool import AcquireResult, get_pool
from .core import (
    BATCH_INTERRUPTED,
    BATCH_NOT_SENT,
    BATCH_SENT,
    MAX_INITIAL_BATCH_BYTES,
    STATUS_CI_NOT_SENT,
    STATUS_CI_PENDING,
    STATUS_CI_SENT,
    STATUS_LABELS_ZH,
    utf8_bytes,
    validate_initial_batch,
)
from .h2_session import ConnectionOutcome, H2ClientSession

log = logging.getLogger("relay.ci_batch")

DEFAULT_NEW_H2 = "http://gateway-new:8443"


class CIBatchValidationError(ValueError):
    """请求不满足协议约束（如批次超 32 KiB、item_id 重复）。"""


def _env_or(key: str, default: str) -> str:
    return os.environ.get(key, default)


def _extract_receipt(receipt) -> dict[str, Any] | None:
    if receipt is None or not receipt.data:
        return None
    try:
        parsed = json.loads(bytes(receipt.data).decode("utf-8"))
        return parsed if isinstance(parsed, dict) else {"raw": parsed}
    except (UnicodeDecodeError, json.JSONDecodeError):
        return {"raw_text": bytes(receipt.data).decode("utf-8", errors="replace")}


def _probe_block(acq: AcquireResult, probe_timeout: float, ack_ttl: float) -> dict[str, Any]:
    probe = acq.probe
    return {
        "waited_for_probe": acq.waited_for_probe,
        "reused_existing_connection": acq.reused,
        "probe_timeout_seconds": probe_timeout,
        "ping_ack_ttl_seconds": ack_ttl,
        "ping_token": probe.token.hex() if probe is not None else None,
        "ping_ack_matched": probe.acked if probe is not None else None,
        "rtt_seconds": probe.elapsed_seconds if probe is not None else None,
        "failure_reason": probe.failure_reason if probe is not None else None,
        "attempts": acq.attempts,
    }


def run_ci_batch(req: CIBatchRequest) -> dict[str, Any]:
    target = req.target_h2_url or _env_or("NEW_H2_URL", DEFAULT_NEW_H2)
    batch_id = req.batch_id or f"ci-batch-{uuid.uuid4().hex[:12]}"

    # ---- 0. 约束校验：正文合计 <= 32 KiB，item_id 唯一 ----
    try:
        total_bytes = validate_initial_batch(req.items)
    except ValueError as exc:
        raise CIBatchValidationError(str(exc)) from exc
    if total_bytes > MAX_INITIAL_BATCH_BYTES:
        raise CIBatchValidationError(
            f"本批正文合计 {total_bytes} > {MAX_INITIAL_BATCH_BYTES}（32 KiB）"
        )

    probe_timeout = req.probe_timeout_seconds
    ack_ttl = req.ping_ack_ttl_seconds
    pool = get_pool()

    # ---- 1. 获取“通过探活”的连接（复用或新建，最多一次换连接）----
    acq = pool.acquire(
        target,
        probe_timeout_seconds=probe_timeout,
        ping_ack_ttl_seconds=ack_ttl,
    )

    base_limits = {
        "batch_max_bytes": MAX_INITIAL_BATCH_BYTES,
        "batch_bytes": total_bytes,
        "item_count": len(req.items),
    }

    if not acq.ok or acq.pooled is None:
        # 连不上/探活失败：本批全部标记未发送，不进入发送阶段。
        log.warning("ci batch %s not sent: %s", batch_id, acq.error)
        items_out = [
            {
                "item_id": it.item_id,
                "index": i,
                "body_bytes": utf8_bytes(it.body),
                "stream_id": None,
                "status": STATUS_CI_NOT_SENT,
                "status_zh": STATUS_LABELS_ZH[STATUS_CI_NOT_SENT],
                "receipt_http_status": None,
                "receipt": None,
                "error": acq.error or "probe failed before sending",
            }
            for i, it in enumerate(req.items)
        ]
        return _assemble(
            batch_status=BATCH_NOT_SENT,
            batch_id=batch_id,
            target=target,
            connection_no=None,
            session=None,
            probe_block=_probe_block(acq, probe_timeout, ack_ttl),
            limits=base_limits,
            items_out=items_out,
            outcome=None,
            send_error=acq.error,
        )

    pooled = acq.pooled
    session: H2ClientSession = pooled.session
    connection_no = pooled.connection_no

    # ---- 2. 在同一条连接上顺序开流发送整批 ----
    stream_ids: list[int] = []
    send_error: str | None = None
    try:
        for it in req.items:
            sid = session.next_stream_id()
            stream_ids.append(sid)
            session.send_report(
                sid,
                it.body.encode("utf-8"),
                item_id=it.item_id,
                batch_id=batch_id,
                content_type=it.content_type,
            )
    except Exception as exc:  # 发送阶段（写 socket / h2 状态机）失败
        send_error = f"send failed before all streams were written: {exc!r}"
        log.warning("ci batch %s send error on conn #%s: %r",
                    batch_id, connection_no, exc)

    # ---- 3. 读取回执：全量结束 / GOAWAY / 断线 / 超时 ----
    outcome: ConnectionOutcome | None = None
    read_error: str | None = None
    if send_error is None:
        try:
            outcome = session.read_batch(
                stream_ids, max_seconds=max(20.0, probe_timeout * 4)
            )
        except Exception as exc:
            read_error = f"read failed after batch start: {exc!r}"
            log.warning("ci batch %s read error on conn #%s: %r",
                        batch_id, connection_no, exc)
    elif stream_ids:
        # 发送阶段就出错：仍尽量读出已到手的回执（对端 RST/EOF 通常很快到达），
        # 保证“保留到手的入账回执”；读不到的项落 pending_verification。
        try:
            outcome = session.read_batch(
                stream_ids, max_seconds=max(2.0, probe_timeout)
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("ci batch %s best-effort drain failed: %r", batch_id, exc)
    if read_error is not None and send_error is None:
        send_error = read_error

    # ---- 4. 连接健康判定：发送开始后断线则摘除，本批不重发 ----
    connection_dead = send_error is not None or not session.is_open()
    if connection_dead:
        reason = send_error or (outcome.disconnect_reason if outcome else "unknown")
        pool.evict(target, connection_no, reason or "dead")

    # ---- 5. 逐项组装：保留到手回执，其余按规则落状态 ----
    items_out: list[dict[str, Any]] = []
    for i, it in enumerate(req.items):
        sid = stream_ids[i] if i < len(stream_ids) else None
        rec = outcome.receipts.get(sid) if (outcome is not None and sid is not None) else None
        has_receipt = bool(
            rec is not None
            and rec.status is not None
            and 200 <= rec.status < 300
            and rec.ended
        )
        if has_receipt:
            items_out.append({
                "item_id": it.item_id,
                "index": i,
                "body_bytes": utf8_bytes(it.body),
                "stream_id": sid,
                "status": STATUS_CI_SENT,
                "status_zh": STATUS_LABELS_ZH[STATUS_CI_SENT],
                "receipt_http_status": rec.status,
                "receipt": _extract_receipt(rec),
                "error": None,
            })
        elif not connection_dead:
            # 连接仍健康但本流没拿到 2xx（如对端 RST 单流 / 非 2xx 响应）：
            # 也按待核对处理，交由 CI 凭 item_id 对账，不自动重发。
            items_out.append({
                "item_id": it.item_id,
                "index": i,
                "body_bytes": utf8_bytes(it.body),
                "stream_id": sid,
                "status": STATUS_CI_PENDING,
                "status_zh": "待核对",
                "receipt_http_status": rec.status if rec is not None else None,
                "receipt": _extract_receipt(rec) if rec is not None else None,
                "error": (rec.error if rec is not None and rec.error else None)
                or "no 2xx receipt on healthy connection",
            })
        else:
            items_out.append({
                "item_id": it.item_id,
                "index": i,
                "body_bytes": utf8_bytes(it.body),
                "stream_id": sid,
                "status": STATUS_CI_PENDING,
                "status_zh": "待核对",
                "receipt_http_status": None,
                "receipt": None,
                "error": send_error
                or (
                    f"connection {outcome.disconnect_reason}: {outcome.disconnect_detail}"
                    if outcome is not None
                    else "connection lost after batch start"
                ),
            })

    if not connection_dead:
        batch_status = BATCH_SENT
        pool.report_batch_finished(target, connection_no)
    else:
        batch_status = BATCH_INTERRUPTED

    return _assemble(
        batch_status=batch_status,
        batch_id=batch_id,
        target=target,
        connection_no=connection_no,
        session=session,
        probe_block=_probe_block(acq, probe_timeout, ack_ttl),
        limits=base_limits,
        items_out=items_out,
        outcome=outcome,
        send_error=send_error,
    )


def _assemble(
    *,
    batch_status: str,
    batch_id: str,
    target: str,
    connection_no: int | None,
    session: H2ClientSession | None,
    probe_block: dict[str, Any],
    limits: dict[str, Any],
    items_out: list[dict[str, Any]],
    outcome: ConnectionOutcome | None,
    send_error: str | None,
) -> dict[str, Any]:
    status_counts = {
        STATUS_CI_SENT: 0,
        STATUS_CI_NOT_SENT: 0,
        STATUS_CI_PENDING: 0,
    }
    for e in items_out:
        status_counts[e["status"]] += 1

    connection_block: dict[str, Any] = {
        "target": target,
        "connection_no": connection_no,
        "reused": probe_block["reused_existing_connection"],
        "healthy_after_batch": session.is_open() if session is not None else False,
        "next_stream_id": session._next_stream_id if session is not None else None,
        "last_ping_ack_rtt_seconds": (
            session.last_ping_rtt_seconds if session is not None else None
        ),
    }
    if outcome is not None:
        connection_block.update({
            "goaway_received": outcome.goaway_received,
            "goaway_last_stream_id": outcome.goaway_last_stream_id,
            "disconnect_reason": outcome.disconnect_reason,
            "disconnect_detail": outcome.disconnect_detail,
        })
    if send_error is not None:
        connection_block["send_error"] = send_error

    return {
        "ok": True,
        "batch_id": batch_id,
        "target": target,
        "batch_status": batch_status,
        "limits": limits,
        "connection": connection_block,
        "probe": probe_block,
        "items": items_out,
        "status_counts": status_counts,
    }
