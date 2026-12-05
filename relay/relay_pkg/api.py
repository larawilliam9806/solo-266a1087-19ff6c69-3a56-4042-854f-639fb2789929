"""FastAPI 联调 API：暴露补送编排、一键演示与账本代理查询。"""

from __future__ import annotations

import os
from typing import Optional
from urllib.parse import urlencode

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware

from .admin_client import AdminAPIError, admin_get
from .ci_models import CIBatchRequest
from .ci_orchestrator import CIBatchValidationError, run_ci_batch
from .connection_pool import get_pool
from .demo import build_demo_request
from .models import DemoRequest, RelayRequest
from .orchestrator import (
    DEFAULT_NEW_ADMIN,
    DEFAULT_NEW_H2,
    DEFAULT_OLD_ADMIN,
    DEFAULT_OLD_H2,
    RelayUpstreamError,
    RelayValidationError,
    run_relay,
)

app = FastAPI(
    title="CI HTTP/2 上报换版补送联调 API",
    version="1.0.0",
    description=(
        "CI 经 HTTP/2 上报构建结果；旧网关换版断连后，按 GOAWAY last stream "
        "判定可安全补送的流，并按调用方正文字节预算走新连接补送。"
    ),
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


def _run(req: RelayRequest) -> dict:
    try:
        return run_relay(req)
    except RelayValidationError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except RelayUpstreamError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@app.get("/healthz", tags=["meta"])
def healthz() -> dict:
    return {
        "ok": True,
        "service": "ci-h2-relay-api",
        "defaults": {
            "old_h2": os.environ.get("OLD_H2_URL", DEFAULT_OLD_H2),
            "new_h2": os.environ.get("NEW_H2_URL", DEFAULT_NEW_H2),
            "old_admin": os.environ.get("OLD_ADMIN_URL", DEFAULT_OLD_ADMIN),
            "new_admin": os.environ.get("NEW_ADMIN_URL", DEFAULT_NEW_ADMIN),
        },
    }


@app.post("/api/v1/relay/run", tags=["relay"])
@app.post("/relay/run", tags=["relay"])
def relay_run(req: RelayRequest) -> dict:
    """执行完整的“首连接批量上报 + 断连判定 + 预算补送”流程。"""
    return _run(req)


@app.post("/api/v1/ci/batch", tags=["ci-batch"])
@app.post("/ci/batch", tags=["ci-batch"])
def ci_batch(req: CIBatchRequest) -> dict:
    """CI 连续批次上报：复用带有效 PING ACK 的 h2 连接，整批 ≤ 32 KiB。

    - 复用前校验 PING ACK 是否匹配且在有效期内，必要时按配置时限重新探活；
    - 探活失败自动换连接，连不上则整批标记 not_sent；
    - 发送开始后断线：保留已到手回执，其余项 pending_verification，本批不重发。
    """
    try:
        return run_ci_batch(req)
    except CIBatchValidationError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/api/v1/ci/pool", tags=["ci-batch"])
def ci_pool_status() -> dict:
    """查看连接池当前持有的 h2 连接、编号与最近 PING ACK 状态（调试/核对用）。"""
    return {"ok": True, "pool": get_pool().snapshot()}


@app.post("/api/v1/relay/demo", tags=["demo"])
def relay_demo(demo: DemoRequest) -> dict:
    """用内置 5 项确定性批次跑一遍完整流程。"""
    return _run(build_demo_request(demo))


@app.get("/api/v1/relay/demo", tags=["demo"])
def relay_demo_get(
    budget_bytes: int = Query(default=1200, ge=0, le=10 * 1024 * 1024),
    scenario: str = Query(default="hold_goaway"),
    goaway_last_index: Optional[int] = Query(default=2, ge=0),
    drop_after_index: Optional[int] = Query(default=1, ge=0),
    batch_id: Optional[str] = Query(default=None),
) -> dict:
    """GET 版演示，浏览器/curl 直接访问即可复现。"""
    if scenario not in ("hold_goaway", "disconnect", "normal"):
        raise HTTPException(
            status_code=400,
            detail="scenario 必须是 hold_goaway | disconnect | normal",
        )
    demo = DemoRequest(
        budget_bytes=budget_bytes,
        scenario=scenario,  # type: ignore[arg-type]
        goaway_last_index=goaway_last_index,
        drop_after_index=drop_after_index,
        batch_id=batch_id,
    )
    return _run(build_demo_request(demo))


def _admin_base(gateway: str) -> str:
    gen = gateway.lower()
    if gen == "old":
        return os.environ.get("OLD_ADMIN_URL", DEFAULT_OLD_ADMIN)
    if gen == "new":
        return os.environ.get("NEW_ADMIN_URL", DEFAULT_NEW_ADMIN)
    raise HTTPException(status_code=400, detail="gateway 必须是 old 或 new")


@app.get("/api/v1/ledger", tags=["ledger"])
def ledger_proxy(
    gateway: str = Query(default="old", description="old 或 new"),
    batch_id: Optional[str] = None,
    item_id: Optional[str] = None,
    limit: int = Query(default=200, ge=1, le=2000),
) -> dict:
    """代理查询指定网关的入账记录（也可直接访问各网关的 /admin/ledger）。"""
    params = {"limit": str(limit)}
    if batch_id:
        params["batch_id"] = batch_id
    if item_id:
        params["item_id"] = item_id
    path = "/admin/ledger?" + urlencode(params)
    try:
        return admin_get(_admin_base(gateway), path)
    except AdminAPIError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@app.get("/api/v1/gateways/{gateway}/health", tags=["ledger"])
def gateway_health(gateway: str) -> dict:
    try:
        return admin_get(_admin_base(gateway), "/healthz")
    except AdminAPIError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
