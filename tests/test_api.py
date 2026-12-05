"""FastAPI 路由层测试：TestClient + 进程内网关栈 + 环境变量路由。"""

from __future__ import annotations

from fastapi.testclient import TestClient

from relay_pkg.api import app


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
