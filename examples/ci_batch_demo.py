#!/usr/bin/env python3
"""CI 连续批次上报示例：/api/v1/ci/batch（连接复用 + PING 探活 + 断连语义）。

前置：`docker compose up --build`（或 bash scripts/run_local.sh）。

演示四段：
  1. 连续两批沿同一条 h2 连接发送（第二批不再等待探活，流号接续）；
  2. 把 ACK 有效期调成 0：每批复用前都重新 PING 探活；
  3. 指向一个连不上的端口：探活/连接失败，整批标记 not_sent；
  4. 武装新网关“回执后硬断开”：本批开始发送后断线，保留到手回执，
     其余项 pending_verification、本批不重发；故障复位后下一批自动换新连接。

只依赖 Python 标准库，直接 `python3 examples/ci_batch_demo.py` 即可。
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.error
import urllib.request
import uuid


def http(method: str, url: str, payload: dict | None = None, timeout: float = 30.0):
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(body)
        except json.JSONDecodeError:
            return exc.code, {"detail": body}


def line(char: str = "-", n: int = 78) -> None:
    print(char * n)


def show_batch(title: str, r: dict) -> None:
    print(f"  {title}")
    print(f"    batch_status      : {r['batch_status']}")
    c, p = r["connection"], r["probe"]
    print(f"    connection_no     : {c['connection_no']} (reused={c['reused']}, "
          f"target={c['target']})")
    print(f"    waited_for_probe  : {p['waited_for_probe']}  "
          f"(timeout={p['probe_timeout_seconds']}s, ack_ttl={p['ping_ack_ttl_seconds']}s"
          + (f", rtt={p['rtt_seconds']:.4f}s" if p.get("rtt_seconds") else "")
          + ")")
    for it in r["items"]:
        print(f"    - item={it['item_id']:<10} stream={it['stream_id']} "
              f"status={it['status']:<20} http={it['receipt_http_status']} "
              f"err={it['error'] or '-'}")
    print(f"    status_counts     : {r['status_counts']}")


def main() -> int:
    ap = argparse.ArgumentParser(description="CI 连续批次上报联调示例")
    ap.add_argument("--base", default="http://localhost:18080")
    ap.add_argument("--new-admin", default="http://localhost:18445",
                    help="新网关管理 API（故障注入用）")
    ap.add_argument("--json", action="store_true", help="额外打印每段原始 JSON")
    args = ap.parse_args()

    endpoint = f"{args.base}/api/v1/ci/batch"

    def post(payload: dict):
        return http("POST", endpoint, payload)

    # ------------------------------------------------------------------ #
    print("=" * 78)
    print("[1] 连续两批：同一条 h2 连接复用，第二批不等待探活，流号接续")
    line("=")
    r1_body = {
        "batch_id": f"ci-demo-1a-{uuid.uuid4().hex[:6]}",
        "probe_timeout_seconds": 3.0,
        "ping_ack_ttl_seconds": 30.0,
        "items": [
            {"item_id": "job-1", "body": json.dumps({"build": "job-1", "ok": True})},
            {"item_id": "job-2", "body": json.dumps({"build": "job-2", "ok": True})},
        ],
    }
    st, r1 = post(r1_body)
    assert st == 200, r1
    title1 = ("第 1 批（冷池：新建连接 + PING 探活）"
              if not r1["connection"]["reused"]
              else "第 1 批（暖池：凭有效 PING ACK 直接复用）")
    show_batch(title1, r1)

    r2_body = dict(r1_body)
    r2_body["batch_id"] = f"ci-demo-1b-{uuid.uuid4().hex[:6]}"
    r2_body["items"] = [
        {"item_id": "job-3", "body": json.dumps({"build": "job-3"})},
        {"item_id": "job-4", "body": json.dumps({"build": "job-4"})},
        {"item_id": "job-5", "body": json.dumps({"build": "job-5"})},
    ]
    st, r2 = post(r2_body)
    assert st == 200, r2
    show_batch("第 2 批（复用连接，ACK 有效期内不再探活）", r2)
    assert r2["connection"]["connection_no"] == r1["connection"]["connection_no"]
    assert r2["probe"]["waited_for_probe"] is False
    # 流号在同一条连接内接续：首批末流 +2 起，连续三个奇数
    base = r1["items"][-1]["stream_id"] + 2
    assert [i["stream_id"] for i in r2["items"]] == [base, base + 2, base + 4]
    print(f"  ✔ 两批 connection_no 相同；第二批 waited_for_probe=False；流号接续 "
          f"{r1['items'][0]['stream_id']},… → {base},{base + 2},{base + 4}")

    # ------------------------------------------------------------------ #
    print("\n" + "=" * 78)
    print("[2] ping_ack_ttl_seconds=0：每次复用前都重新 PING 探活")
    line("=")
    common = {
        "probe_timeout_seconds": 3.0,
        "ping_ack_ttl_seconds": 0,
    }
    st, r3 = post({"batch_id": f"ci-demo-2a-{uuid.uuid4().hex[:6]}",
                   **common, "items": [{"item_id": "t0", "body": "t0"}]})
    st, r4 = post({"batch_id": f"ci-demo-2b-{uuid.uuid4().hex[:6]}",
                   **common, "items": [{"item_id": "t1", "body": "t1"}]})
    assert st == 200, r4
    show_batch("ttl=0 第 1 批", r3)
    show_batch("ttl=0 第 2 批（复用但重新探活）", r4)
    assert r3["probe"]["waited_for_probe"] and r4["probe"]["waited_for_probe"]
    assert r4["connection"]["reused"] is True
    print("  ✔ 两批 waited_for_probe=True，但仍是同一条连接（探活成功无需换连接）")

    # ------------------------------------------------------------------ #
    print("\n" + "=" * 78)
    print("[3] 发送前连不上网关：整批 not_sent，不分配流号")
    line("=")
    st, r5 = post({
        "batch_id": f"ci-demo-3-{uuid.uuid4().hex[:6]}",
        "target_h2_url": "http://127.0.0.1:9",  # discard 端口，通常拒绝连接
        "probe_timeout_seconds": 1.0,
        "items": [{"item_id": "n1", "body": "n1"}, {"item_id": "n2", "body": "n2"}],
    })
    assert st == 200, r5
    show_batch("不可达目标", r5)
    assert r5["batch_status"] == "not_sent"
    assert all(i["status"] == "not_sent" and i["stream_id"] is None for i in r5["items"])
    print("  ✔ batch_status=not_sent；逐项 not_sent 且无流号（本批未进入发送阶段）")

    # ------------------------------------------------------------------ #
    print("\n" + "=" * 78)
    print("[4] 发送开始后断线：保留到手回执，其余待核对，本批不重发")
    line("=")
    # 武装新网关：流 1 的回执发出后立即硬断开（无 GOAWAY）
    arm = {
        "mode": "disconnect_after_receipts",
        "drop_after_stream_id": 1,
    }
    st, armed = http("POST", f"{args.new_admin}/admin/fault/arm", arm)
    assert st == 200, armed
    print(f"  已武装新网关故障: {armed['armed']}")

    st, r6 = post({
        "batch_id": f"ci-demo-4-{uuid.uuid4().hex[:6]}",
        "probe_timeout_seconds": 2.0,
        "items": [
            {"item_id": "cut-0", "body": "0" * 128},
            {"item_id": "cut-1", "body": "1" * 128},
            {"item_id": "cut-2", "body": "2" * 128},
        ],
    })
    assert st == 200, r6
    show_batch("断线批次", r6)
    assert r6["batch_status"] == "interrupted"
    by = {i["item_id"]: i for i in r6["items"]}
    assert by["cut-0"]["status"] == "sent" and by["cut-0"]["receipt_http_status"] == 200
    assert by["cut-1"]["status"] == "pending_verification"
    assert by["cut-2"]["status"] == "pending_verification"
    print("  ✔ cut-0 回执保留(sent)；cut-1/cut-2 待核对；本批未自动重发")

    # 复位故障，下一批应自动换新连接
    st, _ = http("POST", f"{args.new_admin}/admin/fault/reset")
    assert st == 200
    st, r7 = post({
        "batch_id": f"ci-demo-4b-{uuid.uuid4().hex[:6]}",
        "items": [{"item_id": "after-0", "body": "a" * 64},
                  {"item_id": "after-1", "body": "b" * 64}],
    })
    assert st == 200, r7
    show_batch("故障复位后的下一批（自动换新连接）", r7)
    assert r7["batch_status"] == "sent"
    assert r7["connection"]["connection_no"] != r6["connection"]["connection_no"]
    assert [i["stream_id"] for i in r7["items"]] == [1, 3]
    print("  ✔ 旧连接已摘除；新连接编号变化且流号从 1 重新开始")

    st, pool = http("GET", f"{args.base}/api/v1/ci/pool")
    print("\n连接池快照:")
    print(json.dumps(pool, ensure_ascii=False, indent=2))

    if args.json:
        print("\n原始 JSON（最后一批）:")
        print(json.dumps(r7, ensure_ascii=False, indent=2))

    print("\n全部演示断言通过 ✅")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except AssertionError as exc:  # pragma: no cover
        print(f"\n[FATAL] 演示断言失败: {exc}", file=sys.stderr)
        sys.exit(1)
