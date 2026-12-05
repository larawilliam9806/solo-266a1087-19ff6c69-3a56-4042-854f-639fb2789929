"""网关管理/查询 API（FastAPI，HTTP/1.1）。

- GET  /healthz             健康检查 + 当前故障配置
- GET  /admin/fault         查看当前故障注入配置
- POST /admin/fault/arm     设置故障模式（联调编排 API 在跑批前调用）
- POST /admin/fault/reset    恢复 normal
- GET  /admin/ledger        按 batch_id / item_id 查询入账记录
- GET  /admin/ledger/stats  入账统计
"""

from __future__ import annotations

from typing import Any, Literal, Optional

from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from .fault import FaultState
from .ledger import Ledger


class ArmRequest(BaseModel):
    mode: Literal[
        "normal", "hold_goaway", "disconnect", "disconnect_after_receipts"
    ] = "normal"
    goaway_last_stream_id: Optional[int] = Field(default=None, ge=0)
    drop_after_stream_id: Optional[int] = Field(default=None, ge=0)


def create_admin_app(ledger: Ledger, fault: FaultState, generation: str) -> FastAPI:
    app = FastAPI(
        title=f"ci-h2-gateway-admin-{generation}",
        version="1.0.0",
        description="本地 HTTP/2 网关的入账查询与故障注入接口",
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.get("/healthz", tags=["meta"])
    def healthz() -> dict[str, Any]:
        return {
            "ok": True,
            "service": "ci-h2-gateway-admin",
            "generation": generation,
            "fault": fault.get(),
        }

    @app.get("/admin/fault", tags=["fault"])
    def get_fault() -> dict[str, Any]:
        return {"generation": generation, "fault": fault.get()}

    @app.post("/admin/fault/arm", tags=["fault"])
    def arm_fault(req: ArmRequest) -> dict[str, Any]:
        cfg = fault.arm(
            mode=req.mode,
            goaway_last_stream_id=req.goaway_last_stream_id,
            drop_after_stream_id=req.drop_after_stream_id,
        )
        return {"ok": True, "generation": generation, "armed": cfg}

    @app.post("/admin/fault/reset", tags=["fault"])
    def reset_fault() -> dict[str, Any]:
        cfg = fault.reset()
        return {"ok": True, "generation": generation, "armed": cfg}

    @app.get("/admin/ledger", tags=["ledger"])
    def query_ledger(
        batch_id: Optional[str] = Query(default=None),
        item_id: Optional[str] = Query(default=None),
        limit: int = Query(default=200, ge=1, le=2000),
    ) -> dict[str, Any]:
        entries = ledger.query(batch_id=batch_id, item_id=item_id, limit=limit)
        return {
            "generation": generation,
            "count": len(entries),
            "filters": {"batch_id": batch_id, "item_id": item_id},
            "entries": entries,
        }

    @app.get("/admin/ledger/stats", tags=["ledger"])
    def ledger_stats() -> dict[str, Any]:
        return ledger.stats()

    return app
