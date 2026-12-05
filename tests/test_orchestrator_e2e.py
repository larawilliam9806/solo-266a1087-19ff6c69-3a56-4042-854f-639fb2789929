"""进程内全链路测试：真实 h2 网关 + 真实 FastAPI 管理端 + 编排器。

覆盖任务的核心协议规则与预算补送。
"""

from __future__ import annotations

from relay_pkg.demo import build_demo_request
from relay_pkg.models import DemoRequest, RelayRequest, ScenarioSpec
from relay_pkg.orchestrator import run_relay


def _with_urls(req: RelayRequest, stack: dict) -> RelayRequest:
    return req.model_copy(
        update={
            "old_h2_url": stack["old_h2"],
            "new_h2_url": stack["new_h2"],
            "old_admin_url": stack["old_admin"],
            "new_admin_url": stack["new_admin"],
        }
    )


def test_hold_goaway_budget_split(stack):
    req = build_demo_request(
        DemoRequest(
            batch_id="pytest-A",
            budget_bytes=1200,
            scenario="hold_goaway",
            goaway_last_index=2,
        )
    )
    r = run_relay(_with_urls(req, stack))

    oc = r["old_connection"]
    assert oc["goaway_received"] is True
    assert oc["goaway_last_stream_id"] == 5
    assert oc["disconnect_reason"] in ("goaway", "eof")

    m = {it["item_id"]: it for it in r["items"]}
    assert m["build-001"]["original_stream_id"] == 1
    assert m["build-001"]["status"] == "pending_verification"
    assert m["build-002"]["status"] == "pending_verification"
    # 流号 == GOAWAY last 也必须待核对
    assert m["build-003"]["original_stream_id"] == 5
    assert m["build-003"]["status"] == "pending_verification"
    # 流号 > last 且预算够 -> 新连接补送
    assert m["build-004"]["status"] == "resent"
    assert m["build-004"]["resend"]["stream_id"] == 1
    assert m["build-004"]["resend"]["receipt_http_status"] == 200
    assert m["build-005"]["status"] == "budget_deferred"
    assert m["build-005"]["remaining_budget_at_check"] == 300

    assert r["resend_body_bytes"] == 900
    assert r["budget"]["remaining_bytes"] == 300
    assert r["status_counts"] == {
        "acknowledged": 0,
        "pending_verification": 3,
        "resent": 1,
        "budget_deferred": 1,
        "resend_failed": 0,
    }
    assert [d["item_id"] for d in r["deferred_for_ci"]] == ["build-005"]

    # 账本核对：旧网关受理 3 笔且回执均未发出；新网关入账 1 笔
    old_rows = stack["old_ledger"].query(batch_id="pytest-A")
    new_rows = stack["new_ledger"].query(batch_id="pytest-A")
    assert sorted(e["stream_id"] for e in old_rows) == [1, 3, 5]
    assert all(e["receipt_sent"] == 0 for e in old_rows)
    assert len(new_rows) == 1
    assert new_rows[0]["item_id"] == "build-004"
    assert new_rows[0]["receipt_sent"] == 1


def test_hold_goaway_budget_all_fit(stack):
    req = build_demo_request(
        DemoRequest(
            batch_id="pytest-B",
            budget_bytes=4096,
            scenario="hold_goaway",
            goaway_last_index=2,
        )
    )
    r = run_relay(_with_urls(req, stack))
    m = {it["item_id"]: it for it in r["items"]}
    assert m["build-004"]["status"] == "resent"
    assert m["build-005"]["status"] == "resent"
    assert m["build-005"]["resend"]["stream_id"] == 3
    assert r["resend_body_bytes"] == 2700
    assert r["status_counts"]["resent"] == 2
    assert r["status_counts"]["pending_verification"] == 3
    assert len(stack["new_ledger"].query(batch_id="pytest-B")) == 2


def test_disconnect_without_goaway_all_pending(stack):
    req = build_demo_request(
        DemoRequest(
            batch_id="pytest-C",
            budget_bytes=4096,
            scenario="disconnect",
            drop_after_index=1,
        )
    )
    r = run_relay(_with_urls(req, stack))

    oc = r["old_connection"]
    assert oc["goaway_received"] is False
    assert oc["goaway_last_stream_id"] is None
    assert oc["disconnect_reason"] in ("reset", "eof", "timeout")

    assert all(it["status"] == "pending_verification" for it in r["items"])
    assert all(
        it["classification_reason"] == "no_goaway_received" for it in r["items"]
    )
    assert r["resend_body_bytes"] == 0
    assert r["deferred_for_ci"] == []

    # 旧网关在断开前确实入账 2 笔（可查，供人工核对），但规则要求全部待核对
    old_rows = stack["old_ledger"].query(batch_id="pytest-C")
    assert sorted(e["stream_id"] for e in old_rows) == [1, 3]
    assert all(e["receipt_sent"] == 0 for e in old_rows)
    assert stack["new_ledger"].query(batch_id="pytest-C") == []


def test_normal_all_acknowledged(stack):
    req = RelayRequest(
        batch_id="pytest-D",
        budget_bytes=0,
        scenario=ScenarioSpec(mode="normal"),
        items=[
            {"item_id": "a", "body": "A" * 500},
            {"item_id": "b", "body": "B" * 1000},
        ],
    )
    r = run_relay(_with_urls(req, stack))
    m = {it["item_id"]: it for it in r["items"]}
    assert m["a"]["status"] == "acknowledged"
    assert m["a"]["receipt"]["http_status"] == 200
    assert isinstance(m["a"]["receipt"]["body"]["ledger_id"], int)
    assert m["b"]["status"] == "acknowledged"
    assert r["resend_body_bytes"] == 0
    rows = stack["old_ledger"].query(batch_id="pytest-D")
    assert len(rows) == 2 and all(e["receipt_sent"] == 1 for e in rows)


def test_oversized_batch_rejected(stack):
    req = RelayRequest(
        batch_id="pytest-E",
        budget_bytes=0,
        scenario=ScenarioSpec(mode="normal"),
        items=[{"item_id": "big", "body": "x" * 32769}],
    )
    try:
        run_relay(_with_urls(req, stack))
    except Exception as exc:  # noqa: BLE001
        assert "32 KiB" in str(exc)
    else:
        raise AssertionError("oversized batch should be rejected")


def test_exact_32k_single_body_chunked(stack):
    # 单条正文恰好 32768：必须能按 16384 帧分片发出并收到回执
    req = RelayRequest(
        batch_id="pytest-E2",
        budget_bytes=0,
        scenario=ScenarioSpec(mode="normal"),
        items=[{"item_id": "exact-32k", "body": "y" * 32768}],
    )
    r = run_relay(_with_urls(req, stack))
    it = r["items"][0]
    assert it["body_bytes"] == 32768
    assert it["status"] == "acknowledged", r
    rows = stack["old_ledger"].query(batch_id="pytest-E2")
    assert len(rows) == 1 and rows[0]["body_bytes"] == 32768


def test_goaway_boundary_and_greedy_packing(stack):
    req = RelayRequest(
        batch_id="pytest-F",
        budget_bytes=1500,
        scenario=ScenarioSpec(mode="hold_goaway", goaway_last_index=0),
        items=[
            {"item_id": "f0", "body": "0" * 1000},
            {"item_id": "f1", "body": "1" * 1000},
            {"item_id": "f2", "body": "2" * 1000},
        ],
    )
    r = run_relay(_with_urls(req, stack))
    m = {it["item_id"]: it for it in r["items"]}
    assert m["f0"]["original_stream_id"] == 1
    assert m["f0"]["status"] == "pending_verification"  # 1 == L
    assert m["f1"]["status"] == "resent"  # 3 > 1, 1000 <= 1500
    assert r["resend_body_bytes"] == 1000
    assert m["f2"]["status"] == "budget_deferred"  # 1000 > 剩余 500
    assert m["f2"]["remaining_budget_at_check"] == 500
