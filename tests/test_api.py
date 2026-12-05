"""FastAPI 路由层测试：TestClient + 进程内网关栈 + 环境变量路由。"""

from __future__ import annotations

from fastapi.testclient import TestClient

from relay_pkg.api import app
from relay_pkg.connection_pool import reset_pool


def test_health_and_demo_endpoint(stack, monkeypatch):
    monkeypatch.setenv("OLD_H2_URL", stack["old_h2"])
    monkeypatch.setenv("NEW_H2_URL", stack["new_h2"])
    monkeypatch.setenv("OLD_ADMIN_URL", stack["old_admin"])
    monkeypatch.setenv("NEW_ADMIN_URL", stack["new_admin"])

    client = TestClient(app)

    r = client.get("/healthz")
    assert r.status_code == 200
    assert r.json()["ok"] is True

    r = client.post(
        "/api/v1/relay/demo",
        json={
            "batch_id": "api-demo-A",
            "budget_bytes": 1200,
            "scenario": "hold_goaway",
            "goaway_last_index": 2,
        },
    )
    assert r.status_code == 200, r.text
    data = r.json()
    assert data["resend_body_bytes"] == 900
    assert data["status_counts"]["pending_verification"] == 3

    # 兼容别名路径 /relay/run
    r2 = client.post(
        "/relay/run",
        json={
            "batch_id": "api-run-B",
            "budget_bytes": 0,
            "scenario": {"mode": "normal"},
            "items": [{"item_id": "api-x", "body": "ok"}],
        },
    )
    assert r2.status_code == 200, r2.text
    assert r2.json()["items"][0]["status"] == "acknowledged"

    # GET 演示
    r3 = client.get(
        "/api/v1/relay/demo",
        params={"budget_bytes": 4096, "scenario": "hold_goaway",
                "goaway_last_index": 2, "batch_id": "api-demo-C"},
    )
    assert r3.status_code == 200, r3.text
    assert r3.json()["resend_body_bytes"] == 2700

    # 账本代理
    r4 = client.get("/api/v1/ledger", params={"gateway": "old", "batch_id": "api-demo-A"})
    assert r4.status_code == 200, r4.text
    assert r4.json()["count"] == 3

    # 32KiB 约束 -> 400
    r5 = client.post(
        "/api/v1/relay/run",
        json={"budget_bytes": 0, "items": [{"item_id": "big", "body": "a" * 32769}]},
    )
    assert r5.status_code == 400
    assert "32 KiB" in r5.json()["detail"]

    # 非法 scenario -> 422
    r6 = client.post(
        "/api/v1/relay/demo", json={"scenario": "bogus"}
    )
    assert r6.status_code == 422


def test_ci_batch_endpoint_reuse_and_pool(stack, monkeypatch):
    monkeypatch.setenv("OLD_H2_URL", stack["old_h2"])
    monkeypatch.setenv("NEW_H2_URL", stack["new_h2"])
    monkeypatch.setenv("OLD_ADMIN_URL", stack["old_admin"])
    monkeypatch.setenv("NEW_ADMIN_URL", stack["new_admin"])
    reset_pool()
    client = TestClient(app)

    payload = {
        "batch_id": "api-ci-1",
        "probe_timeout_seconds": 2.0,
        "ping_ack_ttl_seconds": 30.0,
        "items": [
            {"item_id": "x", "body": "X" * 80},
            {"item_id": "y", "body": "Y" * 80},
        ],
    }
    r1 = client.post("/api/v1/ci/batch", json=payload)
    assert r1.status_code == 200, r1.text
    d1 = r1.json()
    assert d1["batch_status"] == "sent"
    assert d1["connection"]["connection_no"] == 1
    assert d1["probe"]["waited_for_probe"] is True
    assert [i["stream_id"] for i in d1["items"]] == [1, 3]
    assert all(i["status"] == "sent" and i["receipt_http_status"] == 200
               for i in d1["items"])

    # 第二批：同连接复用，不等待探活，流号接续
    payload["batch_id"] = "api-ci-2"
    payload["items"] = [{"item_id": "z", "body": "Z" * 40}]
    r2 = client.post("/api/v1/ci/batch", json=payload)
    assert r2.status_code == 200, r2.text
    d2 = r2.json()
    assert d2["connection"]["connection_no"] == 1
    assert d2["connection"]["reused"] is True
    assert d2["probe"]["waited_for_probe"] is False
    assert d2["items"][0]["stream_id"] == 5

    # 池状态接口
    r3 = client.get("/api/v1/ci/pool")
    assert r3.status_code == 200
    pool = r3.json()["pool"]
    assert len(pool) == 1 and pool[0]["connection_no"] == 1
    assert pool[0]["healthy"] is True

    # 超 32 KiB -> 400
    r4 = client.post(
        "/api/v1/ci/batch",
        json={"items": [{"item_id": "big", "body": "q" * 32769}]},
    )
    assert r4.status_code == 400
    assert "32 KiB" in r4.json()["detail"]
    reset_pool()
