"""CI 连续批次上报的端到端测试：连接复用 / PING 探活 / 发送前后断连。

使用 conftest.py 中进程内真实 h2 网关栈（new 网关故障可注入）。
"""

from __future__ import annotations

import socket
import threading

import pytest

from relay_pkg.ci_models import CIBatchRequest
from relay_pkg.ci_orchestrator import CIBatchValidationError, run_ci_batch
from relay_pkg.connection_pool import reset_pool
from relay_pkg.h2_session import H2ClientSession


@pytest.fixture(autouse=True)
def _clean_pool():
    reset_pool()
    yield
    reset_pool()


# --------------------------------------------------------------------- #
# 1. 连续批次复用同一条连接
# --------------------------------------------------------------------- #
def test_ci_batch_reuses_connection_without_reprobe(stack):
    r1 = run_ci_batch(
        CIBatchRequest(
            batch_id="ci-reuse-1",
            target_h2_url=stack["new_h2"],
            items=[{"item_id": "a", "body": "A" * 100},
                   {"item_id": "b", "body": "B" * 100}],
        )
    )
    assert r1["batch_status"] == "sent"
    assert r1["connection"]["connection_no"] == 1
    assert r1["connection"]["reused"] is False
    assert r1["probe"]["waited_for_probe"] is True
    assert r1["probe"]["ping_ack_matched"] is True
    assert [it["stream_id"] for it in r1["items"]] == [1, 3]
    assert all(it["status"] == "sent" for it in r1["items"])
    assert all(it["receipt_http_status"] == 200 for it in r1["items"])

    r2 = run_ci_batch(
        CIBatchRequest(
            batch_id="ci-reuse-2",
            target_h2_url=stack["new_h2"],
            items=[{"item_id": "c", "body": "C" * 100},
                   {"item_id": "d", "body": "D" * 100},
                   {"item_id": "e", "body": "E" * 100}],
        )
    )
    # 同一条连接、同一编号；ACK 仍在有效期内 => 本批不再等待探活
    assert r2["connection"]["connection_no"] == 1
    assert r2["connection"]["reused"] is True
    assert r2["probe"]["waited_for_probe"] is False
    assert r2["probe"]["ping_ack_matched"] is None
    # 流号在连接内跨批次单调递增，不重置
    assert [it["stream_id"] for it in r2["items"]] == [5, 7, 9]
    assert r2["status_counts"] == {"sent": 3, "not_sent": 0, "pending_verification": 0}

    # 第三批继续复用，流号接着增长
    r3 = run_ci_batch(
        CIBatchRequest(
            batch_id="ci-reuse-3",
            target_h2_url=stack["new_h2"],
            items=[{"item_id": "f", "body": "F" * 50}],
        )
    )
    assert r3["connection"]["connection_no"] == 1
    assert r3["items"][0]["stream_id"] == 11


def test_ci_batch_ttl_zero_forces_probe_every_time(stack):
    common = dict(ping_ack_ttl_seconds=0, probe_timeout_seconds=3.0)
    r1 = run_ci_batch(CIBatchRequest(
        batch_id="ci-ttl-1", target_h2_url=stack["new_h2"],
        items=[{"item_id": "a", "body": "a"}], **common,
    ))
    r2 = run_ci_batch(CIBatchRequest(
        batch_id="ci-ttl-2", target_h2_url=stack["new_h2"],
        items=[{"item_id": "b", "body": "b"}], **common,
    ))
    assert r1["probe"]["waited_for_probe"] is True
    assert r2["probe"]["waited_for_probe"] is True
    # 仍是同一条连接（探活成功，无需换连接）
    assert r1["connection"]["connection_no"] == r2["connection"]["connection_no"] == 1
    assert r2["connection"]["reused"] is True


def test_ci_batch_probe_timeout_configurable(stack):
    r = run_ci_batch(CIBatchRequest(
        batch_id="ci-cfg", target_h2_url=stack["new_h2"],
        items=[{"item_id": "a", "body": "a"}],
        probe_timeout_seconds=0.25, ping_ack_ttl_seconds=0,
    ))
    assert r["probe"]["probe_timeout_seconds"] == 0.25
    assert r["probe"]["ping_ack_ttl_seconds"] == 0
    assert r["batch_status"] == "sent"


# --------------------------------------------------------------------- #
# 2. 发送前：连不上 / 探活失败 => 整批未发送
# --------------------------------------------------------------------- #
def test_ci_batch_not_sent_when_gateway_unreachable(stack):
    # 找一个必然拒绝连接的端口
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    dead_port = sock.getsockname()[1]
    sock.close()

    r = run_ci_batch(CIBatchRequest(
        batch_id="ci-dead", target_h2_url=f"http://127.0.0.1:{dead_port}",
        items=[{"item_id": "x", "body": "x" * 10},
               {"item_id": "y", "body": "y" * 10}],
        probe_timeout_seconds=1.0,
    ))
    assert r["batch_status"] == "not_sent"
    assert r["connection"]["connection_no"] is None
    assert all(it["status"] == "not_sent" for it in r["items"])
    assert all(it["stream_id"] is None for it in r["items"])
    assert r["status_counts"]["not_sent"] == 2
    phases = [a["phase"] for a in r["probe"]["attempts"]]
    assert "connect_new" in phases
    assert any(a.get("failure_reason") == "connect_failed" for a in r["probe"]["attempts"])


def test_ci_batch_probe_failure_on_pooled_conn_then_replaced(stack):
    pool = reset_pool()
    # 先拿到一条健康的池化连接 #1
    acq = pool.acquire(
        stack["new_h2"], probe_timeout_seconds=3.0, ping_ack_ttl_seconds=30.0
    )
    assert acq.ok and acq.pooled.connection_no == 1

    # 人为破坏底层 socket，下一次探活必失败（EOF/RST）
    acq.pooled.session._sock.close()

    r = run_ci_batch(CIBatchRequest(
        batch_id="ci-replace", target_h2_url=stack["new_h2"],
        items=[{"item_id": "a", "body": "a" * 10}],
        ping_ack_ttl_seconds=0,  # 强制走探活分支
        probe_timeout_seconds=2.0,
    ))
    assert r["batch_status"] == "sent"
    # 旧连接摘除后新建 #2，且新连接探活成功
    assert r["connection"]["connection_no"] == 2
    assert r["connection"]["reused"] is False
    assert r["probe"]["waited_for_probe"] is True
    phases = [(a["connection_no"], a["phase"], a["ok"]) for a in r["probe"]["attempts"]]
    assert (1, "probe_existing", False) in phases
    assert (2, "connect_new", True) in phases
    assert (2, "probe_new", True) in phases


def test_ci_batch_probe_fail_all_the_way_not_sent():
    # 对端接受 TCP 后立刻关闭：connect 成功但 PING 必然失败
    closed = threading.Event()

    def _serve(srv):
        srv.listen(1)
        conn, _ = srv.accept()
        conn.close()
        closed.set()

    srv = socket.socket()
    srv.bind(("127.0.0.1", 0))
    t = threading.Thread(target=_serve, args=(srv,), daemon=True)
    t.start()
    target = f"http://127.0.0.1:{srv.getsockname()[1]}"
    try:
        r = run_ci_batch(CIBatchRequest(
            batch_id="ci-probe-dead", target_h2_url=target,
            items=[{"item_id": "a", "body": "a"}],
            probe_timeout_seconds=2.0,
        ))
    finally:
        srv.close()
    closed.wait(2)
    assert r["batch_status"] == "not_sent"
    assert r["items"][0]["status"] == "not_sent"
    reasons = [a.get("failure_reason") for a in r["probe"]["attempts"]]
    assert "eof" in reasons or "reset" in reasons or "protocol" in reasons


# --------------------------------------------------------------------- #
# 3. 发送开始后断线：保留到手回执，其余待核对，本批不重发
# --------------------------------------------------------------------- #
def test_ci_batch_interrupted_keeps_receipts_and_evicts_conn(stack):
    # 新网关：流 1 回执发出后硬断开（无 GOAWAY）
    stack["new_fault"].arm(
        mode="disconnect_after_receipts", drop_after_stream_id=1
    )
    try:
        r = run_ci_batch(CIBatchRequest(
            batch_id="ci-cut", target_h2_url=stack["new_h2"],
            items=[
                {"item_id": "p0", "body": "0" * 100},
                {"item_id": "p1", "body": "1" * 100},
                {"item_id": "p2", "body": "2" * 100},
            ],
            probe_timeout_seconds=2.0,
        ))
    finally:
        stack["new_fault"].reset()

    assert r["batch_status"] == "interrupted"
    assert r["connection"]["connection_no"] == 1
    assert r["connection"]["healthy_after_batch"] is False
    by_id = {it["item_id"]: it for it in r["items"]}
    # 到手的入账回执保留
    assert by_id["p0"]["status"] == "sent"
    assert by_id["p0"]["stream_id"] == 1
    assert by_id["p0"]["receipt_http_status"] == 200
    assert by_id["p0"]["receipt"]["ledger_id"] is not None
    # 其余项待核对；本批不重发（状态里没有 resent/not_sent 翻转）
    assert by_id["p1"]["status"] == "pending_verification"
    assert by_id["p2"]["status"] == "pending_verification"
    assert r["status_counts"] == {"sent": 1, "not_sent": 0, "pending_verification": 2}

    # 网关账本里恰有断开前受理的 1 笔，且回执已发
    rows = stack["new_ledger"].query(batch_id="ci-cut")
    assert len(rows) == 1
    assert rows[0]["item_id"] == "p0" and rows[0]["receipt_sent"] == 1

    # 故障复位后下一批：池里旧连接已摘除，自动新建 #2 并成功发送
    r2 = run_ci_batch(CIBatchRequest(
        batch_id="ci-after-cut", target_h2_url=stack["new_h2"],
        items=[{"item_id": "q0", "body": "q" * 60},
               {"item_id": "q1", "body": "r" * 60}],
    ))
    assert r2["batch_status"] == "sent"
    assert r2["connection"]["connection_no"] == 2
    assert [it["stream_id"] for it in r2["items"]] == [1, 3]
    assert all(it["status"] == "sent" for it in r2["items"])


def test_ci_batch_goaway_mid_batch_marks_rest_pending(stack):
    # hold_goaway 会扣回执：流 1 处理完即 GOAWAY，没有任何到手回执 => 全待核对
    stack["new_fault"].arm(mode="hold_goaway", goaway_last_stream_id=1)
    try:
        r = run_ci_batch(CIBatchRequest(
            batch_id="ci-goaway", target_h2_url=stack["new_h2"],
            items=[{"item_id": "g0", "body": "g" * 50},
                   {"item_id": "g1", "body": "h" * 50}],
            probe_timeout_seconds=2.0,
        ))
    finally:
        stack["new_fault"].reset()

    assert r["batch_status"] == "interrupted"
    assert r["connection"]["goaway_received"] is True
    assert r["connection"]["goaway_last_stream_id"] == 1
    assert all(it["status"] == "pending_verification" for it in r["items"])


# --------------------------------------------------------------------- #
# 4. 32 KiB 约束与纯逻辑
# --------------------------------------------------------------------- #
def test_ci_batch_32kib_limit(stack):
    ok = run_ci_batch(CIBatchRequest(
        batch_id="ci-32k-ok", target_h2_url=stack["new_h2"],
        items=[{"item_id": "exact", "body": "z" * 32768}],
    ))
    assert ok["batch_status"] == "sent"
    assert ok["items"][0]["body_bytes"] == 32768

    with pytest.raises(CIBatchValidationError, match="32 KiB"):
        run_ci_batch(CIBatchRequest(
            batch_id="ci-32k-bad", target_h2_url=stack["new_h2"],
            items=[{"item_id": "too-big", "body": "z" * 32769}],
        ))


def test_ci_batch_duplicate_item_id_rejected(stack):
    with pytest.raises(CIBatchValidationError, match="唯一"):
        run_ci_batch(CIBatchRequest(
            batch_id="ci-dup", target_h2_url=stack["new_h2"],
            items=[{"item_id": "same", "body": "a"},
                   {"item_id": "same", "body": "b"}],
        ))


def test_ping_ack_ttl_logic_is_pure():
    s = H2ClientSession("http://127.0.0.1:1")
    assert s.has_fresh_ping_ack(30.0, now=100.0) is False
    s.last_ping_ack_at = 100.0
    assert s.has_fresh_ping_ack(30.0, now=129.9) is True
    assert s.has_fresh_ping_ack(30.0, now=130.1) is False
    assert s.has_fresh_ping_ack(0.0, now=100.0) is False  # ttl=0 必须重新探活


def test_stream_ids_allocate_per_connection():
    s = H2ClientSession("http://127.0.0.1:1")
    assert [s.next_stream_id() for _ in range(4)] == [1, 3, 5, 7]
    s2 = H2ClientSession("http://127.0.0.1:1")
    assert s2.next_stream_id() == 1  # 新连接流号从头开始
