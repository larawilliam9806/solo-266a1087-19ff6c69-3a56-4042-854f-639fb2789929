"""pytest 公共配置：把两个服务包加入 sys.path，并启动进程内网关栈。"""

from __future__ import annotations

import os
import sys
import threading
import time
import urllib.request
from pathlib import Path

import pytest
import uvicorn

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "gateway"))
sys.path.insert(0, str(ROOT / "relay"))

from gateway_pkg.admin import create_admin_app  # noqa: E402
from gateway_pkg.fault import FaultState  # noqa: E402
from gateway_pkg.h2_server import H2IngestServer  # noqa: E402
from gateway_pkg.ledger import Ledger  # noqa: E402


class _AdminThread:
    def __init__(self, app):
        self.config = uvicorn.Config(
            app,
            host="127.0.0.1",
            port=0,
            log_level="error",
        )
        self.server = uvicorn.Server(self.config)
        self.thread = threading.Thread(
            target=self.server.run, name="test-admin", daemon=True
        )

    def start(self) -> str:
        self.thread.start()
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            servers = getattr(self.server, "servers", None)
            if servers:
                listener_sock = servers[0].sockets[0]
                port = listener_sock.getsockname()[1]
                base = f"http://127.0.0.1:{port}"
                for _ in range(50):
                    try:
                        with urllib.request.urlopen(base + "/healthz", timeout=1) as r:
                            if r.status == 200:
                                return base
                    except OSError:
                        time.sleep(0.05)
            time.sleep(0.02)
        raise RuntimeError("test admin server did not become ready")

    def stop(self) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=5)


@pytest.fixture()
def stack(tmp_path):
    """启动 old(故障可控) + new(正常) 两套网关（h2 + FastAPI admin）。"""
    old_ledger = Ledger(str(tmp_path / "old.db"), "old")
    new_ledger = Ledger(str(tmp_path / "new.db"), "new")
    old_fault = FaultState()
    new_fault = FaultState()

    old_h2 = H2IngestServer("127.0.0.1", 0, old_ledger, old_fault, name="test-old")
    new_h2 = H2IngestServer("127.0.0.1", 0, new_ledger, new_fault, name="test-new")
    old_h2.start()
    new_h2.start()

    old_admin = _AdminThread(create_admin_app(old_ledger, old_fault, "old"))
    new_admin = _AdminThread(create_admin_app(new_ledger, new_fault, "new"))
    old_admin_base = old_admin.start()
    new_admin_base = new_admin.start()

    yield {
        "old_h2": f"http://127.0.0.1:{old_h2.actual_port}",
        "new_h2": f"http://127.0.0.1:{new_h2.actual_port}",
        "old_admin": old_admin_base,
        "new_admin": new_admin_base,
        "old_ledger": old_ledger,
        "new_ledger": new_ledger,
        "old_fault": old_fault,
        "new_fault": new_fault,
    }

    old_admin.stop()
    new_admin.stop()
    old_h2.stop()
    new_h2.stop()
    old_ledger.close()
    new_ledger.close()
