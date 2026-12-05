"""网关进程入口：同时启动 h2 上报端口与 FastAPI 管理端口。

环境变量：
  GATEWAY_GENERATION  old / new / local（写入账本 generation 字段）
  H2_HOST / H2_PORT   HTTP/2 h2c 监听地址（默认 0.0.0.0:8443）
  ADMIN_HOST / ADMIN_PORT  管理/入账查询 API（默认 0.0.0.0:8444）
  LEDGER_DB           SQLite 路径（默认 /data/ledger.db）
"""

from __future__ import annotations

import logging
import os

import uvicorn

from .admin import create_admin_app
from .fault import FaultState
from .h2_server import H2IngestServer
from .ledger import Ledger


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    generation = os.environ.get("GATEWAY_GENERATION", "local")
    h2_host = os.environ.get("H2_HOST", "0.0.0.0")
    h2_port = int(os.environ.get("H2_PORT", "8443"))
    admin_host = os.environ.get("ADMIN_HOST", "0.0.0.0")
    admin_port = int(os.environ.get("ADMIN_PORT", "8444"))
    db_path = os.environ.get("LEDGER_DB", "/data/ledger.db")

    ledger = Ledger(db_path, generation)
    fault = FaultState()
    h2_server = H2IngestServer(h2_host, h2_port, ledger, fault, name=f"gw-{generation}")
    h2_server.start()

    app = create_admin_app(ledger, fault, generation)
    config = uvicorn.Config(
        app,
        host=admin_host,
        port=admin_port,
        log_level="info",
        access_log=False,
    )
    uvicorn.Server(config).run()


if __name__ == "__main__":
    main()
