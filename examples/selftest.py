#!/usr/bin/env python3
"""端到端自测：对已启动的联调栈（docker compose 或 scripts/run_local.sh）
执行关键功能断言，并核对网关入账记录。

只依赖 Python 标准库。退出码 0 = 全部通过。

用法：
  python3 examples/selftest.py
  python3 examples/selftest.py --api-base http://127.0.0.1:18080 \
      --old-admin http://127.0.0.1:18444 --new-admin http://127.0.0.1:18445
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

PASS = 0
FAIL = 0
FAILURES: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  \033[32mPASS\033[0m  {name}")
    else:
        FAIL += 1
        FAILURES.append(f"{name} {detail}")
        print(f"  \033[31mFAIL\033[0m  {name}  {detail}")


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


def wait_healthy(base: str, path: str, timeout: float = 30.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            status, _ = http("GET", f"{base}{path}", timeout=3)
            if status == 200:
                return True
        except Exception:  # noqa: BLE001
            pass
        time.sleep(0.5)
    return False


def ledger(admin: str, batch_id: str) -> list[dict]:
    q = urllib.parse.urlencode({"batch_id": batch_id, "limit": 500})
    _, body = http("GET", f"{admin}/admin/ledger?{q}")
    return body.get("entries", [])


def item_map(result: dict) -> dict[str, dict]:
    return {it["item_id"]: it for it in result["items"]}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--api-base", default="http://localhost:18080")
    ap.add_argument("--old-admin", default="http://localhost:18444")
    ap.add_argument("--new-admin", default="http://localhost:18445")
    args = ap.parse_args()

    print(f"等待服务就绪: {args.api_base}")
    if not wait_healthy(args.api_base, "/healthz"):
        print(f"[FATAL] relay-api 不可用: {args.api_base}/healthz", file=sys.stderr)
        return 2
    if not wait_healthy(args.old_admin, "/healthz"):
        print(f"[FATAL] old gateway admin 不可用: {args.old_admin}", file=sys.stderr)
        return 2
    if not wait_healthy(args.new_admin, "/healthz"):
        print(f"[FATAL] new gateway admin 不可用: {args.new_admin}", file=sys.stderr)
        return 2
    print("服务全部就绪，开始断言。\n")

    # ------------------------------------------------------------------ #
    # A. hold_goaway + 预算 1200：3 待核对 / 1 补送 / 1 预算 deferred
    # ------------------------------------------------------------------ #
    print("[A] hold_goaway：扣回执 + GOAWAY(last=5)，预算 1200")
    batch_a = f"selftest-A-{uuid.uuid4().hex[:8]}"
    status, r = http(
        "POST",
        f"{args.api_base}/api/v1/relay/demo",
        {
            "batch_id": batch_a,
            "budget_bytes": 1200,
            "scenario": "hold_goaway",
            "goaway_last_index": 2,
        },
    )
    check("A HTTP 200", status == 200, f"status={status} body={r}")
    if status == 200:
        m = item_map(r)
        oc = r["old_connection"]
        check("A 收到 GOAWAY", oc["goaway_received"] is True, str(oc))
        check("A GOAWAY last_stream_id == 5", oc["goaway_last_stream_id"] == 5,
              str(oc["goaway_last_stream_id"]))
        check("A 旧连接断开原因为 goaway/eof", oc["disconnect_reason"] in ("goaway", "eof"),
              str(oc["disconnect_reason"]))
        check("A build-001 流1 -> pending",
              m["build-001"]["original_stream_id"] == 1
              and m["build-001"]["status"] == "pending_verification"
              and m["build-001"]["classification_reason"]
              == "unconfirmed_stream_at_or_below_goaway_last",
              json.dumps(m["build-001"], ensure_ascii=False))
        check("A build-002 流3 -> pending",
              m["build-002"]["original_stream_id"] == 3
              and m["build-002"]["status"] == "pending_verification")
        check("A build-003 流5(==L) -> pending（边界）",
              m["build-003"]["original_stream_id"] == 5
              and m["build-003"]["status"] == "pending_verification",
              json.dumps(m["build-003"], ensure_ascii=False))
        check("A build-004 流7(>L,900B) -> resent",
              m["build-004"]["original_stream_id"] == 7
              and m["build-004"]["body_bytes"] == 900
              and m["build-004"]["status"] == "resent"
              and m["build-004"]["resend"]["stream_id"] == 1
              and m["build-004"]["resend"]["receipt_http_status"] == 200,
              json.dumps(m["build-004"], ensure_ascii=False))
        check("A build-005 流9(>L,1800B) -> budget_deferred",
              m["build-005"]["original_stream_id"] == 9
              and m["build-005"]["status"] == "budget_deferred"
              and m["build-005"]["remaining_budget_at_check"] == 300,
              json.dumps(m["build-005"], ensure_ascii=False))
        check("A resend_body_bytes == 900", r["resend_body_bytes"] == 900,
              f"got {r['resend_body_bytes']}")
        check("A 预算剩余 300", r["budget"]["remaining_bytes"] == 300,
              str(r["budget"]))
        check("A 状态计数 0/3/1/1/0",
              r["status_counts"] == {
                  "acknowledged": 0, "pending_verification": 3,
                  "resent": 1, "budget_deferred": 1, "resend_failed": 0},
              str(r["status_counts"]))
        check("A deferred_for_ci 仅 build-005",
              [d["item_id"] for d in r["deferred_for_ci"]] == ["build-005"])
        check("A pending_verification 3 项",
              sorted(p["item_id"] for p in r["pending_verification"])
              == ["build-001", "build-002", "build-003"])

        old_rows = ledger(args.old_admin, batch_a)
        new_rows = ledger(args.new_admin, batch_a)
        check("A 旧网关入账恰好 3 笔（流1/3/5，回执扣住）",
              len(old_rows) == 3 and sorted(e["stream_id"] for e in old_rows) == [1, 3, 5]
              and all(e["receipt_sent"] == 0 for e in old_rows),
              json.dumps([(e["id"], e["item_id"], e["stream_id"], e["receipt_sent"]) for e in old_rows]))
        check("A 新网关入账恰好 1 笔（build-004 补送）",
              len(new_rows) == 1 and new_rows[0]["item_id"] == "build-004"
              and new_rows[0]["stream_id"] == 1,
              json.dumps([(e["id"], e["item_id"], e["stream_id"]) for e in new_rows]))
        check("A 新账包含原流号标记 x-resend-of-stream=7",
              any("\"x_resend_of_stream\": \"7\"" in (e.get("detail") or "") for e in new_rows),
              str([e.get("detail") for e in new_rows]))

    # ------------------------------------------------------------------ #
    # B. hold_goaway + 预算 4096：两个候选都补送，字节合计 2700
    # ------------------------------------------------------------------ #
    print("[B] hold_goaway：预算充足，流 7/9 全部补送")
    batch_b = f"selftest-B-{uuid.uuid4().hex[:8]}"
    status, r = http(
        "POST", f"{args.api_base}/api/v1/relay/demo",
        {"batch_id": batch_b, "budget_bytes": 4096,
         "scenario": "hold_goaway", "goaway_last_index": 2},
    )
    check("B HTTP 200", status == 200, f"status={status} body={r}")
    if status == 200:
        m = item_map(r)
        check("B build-004 resent (新流1)",
              m["build-004"]["status"] == "resent" and m["build-004"]["resend"]["stream_id"] == 1)
        check("B build-005 resent (新流3)",
              m["build-005"]["status"] == "resent" and m["build-005"]["resend"]["stream_id"] == 3
              and m["build-005"]["resend"]["body_bytes"] == 1800,
              json.dumps(m["build-005"].get("resend"), ensure_ascii=False))
        check("B resend_body_bytes == 2700", r["resend_body_bytes"] == 2700,
              f"got {r['resend_body_bytes']}")
        check("B 计数 pending=3 resent=2",
              r["status_counts"]["pending_verification"] == 3
              and r["status_counts"]["resent"] == 2
              and r["status_counts"]["budget_deferred"] == 0,
              str(r["status_counts"]))
        old_rows = ledger(args.old_admin, batch_b)
        new_rows = ledger(args.new_admin, batch_b)
        check("B 旧账 3 笔 / 新账 2 笔", len(old_rows) == 3 and len(new_rows) == 2,
              f"old={len(old_rows)} new={len(new_rows)}")

    # ------------------------------------------------------------------ #
    # C. disconnect：无 GOAWAY，未确认全部待核对；旧账可查
    # ------------------------------------------------------------------ #
    print("[C] disconnect：旧网关直接断开（无 GOAWAY）")
    batch_c = f"selftest-C-{uuid.uuid4().hex[:8]}"
    status, r = http(
        "POST", f"{args.api_base}/api/v1/relay/demo",
        {"batch_id": batch_c, "budget_bytes": 4096,
         "scenario": "disconnect", "drop_after_index": 1},
    )
    check("C HTTP 200", status == 200, f"status={status} body={r}")
    if status == 200:
        oc = r["old_connection"]
        check("C 未收到 GOAWAY", oc["goaway_received"] is False
              and oc["goaway_last_stream_id"] is None, str(oc))
        check("C 断开原因 reset/eof/timeout",
              oc["disconnect_reason"] in ("reset", "eof", "timeout"),
              str(oc["disconnect_reason"]))
        check("C 5 项全部 pending_verification 且原因 no_goaway",
              all(it["status"] == "pending_verification"
                  and it["classification_reason"] == "no_goaway_received"
                  for it in r["items"]),
              json.dumps([(i["item_id"], i["status"], i["classification_reason"])
                          for i in r["items"]], ensure_ascii=False))
        check("C resend_body_bytes == 0", r["resend_body_bytes"] == 0)
        check("C deferred 为空", r["deferred_for_ci"] == [])
        old_rows = ledger(args.old_admin, batch_c)
        check("C 旧网关已入账 2 笔（流1/3，断开前受理）但均无回执",
              len(old_rows) == 2 and sorted(e["stream_id"] for e in old_rows) == [1, 3]
              and all(e["receipt_sent"] == 0 for e in old_rows),
              json.dumps([(e["id"], e["item_id"], e["stream_id"]) for e in old_rows]))
        new_rows = ledger(args.new_admin, batch_c)
        check("C 新网关无该批次账（未补送）", len(new_rows) == 0, f"new={len(new_rows)}")

    # ------------------------------------------------------------------ #
    # D. normal：自定义批次，全部回执；预算 0 也不影响（无候选）
    # ------------------------------------------------------------------ #
    print("[D] normal：旧网关正常收件，全部保留回执结果")
    batch_d = f"selftest-D-{uuid.uuid4().hex[:8]}"
    status, r = http(
        "POST", f"{args.api_base}/api/v1/relay/run",
        {
            "batch_id": batch_d,
            "budget_bytes": 0,
            "scenario": {"mode": "normal"},
            "items": [
                {"item_id": "custom-a", "body": "A" * 500},
                {"item_id": "custom-b", "body": "B" * 1000},
            ],
        },
    )
    check("D HTTP 200", status == 200, f"status={status} body={r}")
    if status == 200:
        m = item_map(r)
        check("D 两项均 acknowledged 且有 ledger_id",
              m["custom-a"]["status"] == "acknowledged"
              and m["custom-a"]["receipt"]["http_status"] == 200
              and isinstance(m["custom-a"]["receipt"]["body"].get("ledger_id"), int)
              and m["custom-b"]["status"] == "acknowledged",
              json.dumps(r["items"], ensure_ascii=False)[:800])
        check("D resend_body_bytes == 0", r["resend_body_bytes"] == 0)
        old_rows = ledger(args.old_admin, batch_d)
        check("D 旧账 2 笔且回执已发",
              len(old_rows) == 2 and all(e["receipt_sent"] == 1 for e in old_rows),
              json.dumps([(e["item_id"], e["receipt_sent"]) for e in old_rows]))

    # ------------------------------------------------------------------ #
    # E. 32 KiB 首批上限：32769 拒绝(400)，32768 放行
    # ------------------------------------------------------------------ #
    print("[E] 32 KiB 批次上限边界")
    batch_e1 = f"selftest-E1-{uuid.uuid4().hex[:8]}"
    status, body = http(
        "POST", f"{args.api_base}/api/v1/relay/run",
        {"batch_id": batch_e1, "budget_bytes": 0,
         "scenario": {"mode": "normal"},
         "items": [{"item_id": "too-big", "body": "x" * 32769}]},
    )
    check("E1 32769 字节被拒 HTTP 400", status == 400, f"status={status} body={body}")

    batch_e2 = f"selftest-E2-{uuid.uuid4().hex[:8]}"
    status, r = http(
        "POST", f"{args.api_base}/api/v1/relay/run",
        {"batch_id": batch_e2, "budget_bytes": 0,
         "scenario": {"mode": "normal"},
         "items": [{"item_id": "exact-32k", "body": "y" * 32768}]},
        timeout=40,
    )
    check("E2 恰好 32768 字节放行并 acknowledged",
          status == 200 and r.get("items", [{}])[0].get("status") == "acknowledged",
          f"status={status} body={json.dumps(r, ensure_ascii=False)[:400]}")

    # ------------------------------------------------------------------ #
    # F. 自定义 GOAWAY 边界 + 跳过装不下项继续装后面的小项
    #    3 项各 1000B；goaway_last_index=0 -> L=1；候选流 3/5；预算 1500
    #    流3(1000) 装下；流5(1000) 剩 500 装不下 -> deferred
    # ------------------------------------------------------------------ #
    print("[F] 自定义边界：L=流1，预算贪心")
    batch_f = f"selftest-F-{uuid.uuid4().hex[:8]}"
    status, r = http(
        "POST", f"{args.api_base}/api/v1/relay/run",
        {
            "batch_id": batch_f,
            "budget_bytes": 1500,
            "scenario": {"mode": "hold_goaway", "goaway_last_index": 0},
            "items": [
                {"item_id": "f0", "body": "0" * 1000},
                {"item_id": "f1", "body": "1" * 1000},
                {"item_id": "f2", "body": "2" * 1000},
            ],
        },
    )
    check("F HTTP 200", status == 200, f"status={status} body={r}")
    if status == 200:
        m = item_map(r)
        check("F f0 流1==L -> pending", m["f0"]["status"] == "pending_verification",
              json.dumps(m["f0"], ensure_ascii=False)[:500])
        check("F f1 流3> L -> resent (新流1, 1000B)",
              m["f1"]["status"] == "resent" and m["f1"]["resend"]["stream_id"] == 1
              and r["resend_body_bytes"] == 1000,
              json.dumps(m["f1"], ensure_ascii=False)[:500])
        check("F f2 流5 -> budget_deferred",
              m["f2"]["status"] == "budget_deferred"
              and m["f2"]["remaining_budget_at_check"] == 500,
              json.dumps(m["f2"], ensure_ascii=False)[:500])

    # ------------------------------------------------------------------ #
    # G. 账本统计接口可查
    # ------------------------------------------------------------------ #
    print("[G] 网关统计接口")
    st, old_stats = http("GET", f"{args.old_admin}/admin/ledger/stats")
    check("G old stats 200 且有入账", st == 200 and old_stats.get("total_entries", 0) > 0,
          str(old_stats)[:300])
    st, new_stats = http("GET", f"{args.new_admin}/admin/ledger/stats")
    check("G new stats 200 且有入账", st == 200 and new_stats.get("total_entries", 0) > 0,
          str(new_stats)[:300])

    # ------------------------------------------------------------------ #
    # H. CI 连续批次接口 /api/v1/ci/batch
    #    H1 连续复用：同连接编号、第二批不探活、流号接续
    #    H2 ttl=0：每批复用前重新探活
    #    H3 发送前连不上：整批 not_sent
    #    H4 发送后断线：保留到手回执、其余待核对、不重发，之后自动换新连接
    # ------------------------------------------------------------------ #
    print("[H] CI 连续批次：连接复用 / PING 探活 / 发送前后断连")
    ci = f"{args.api_base}/api/v1/ci/batch"

    # H1 连续两批复用（不假设池为空：连接编号取首批实际值，后续做相对断言）
    b_h1a = f"selftest-H1a-{uuid.uuid4().hex[:8]}"
    st, h1a = http("POST", ci, {
        "batch_id": b_h1a, "probe_timeout_seconds": 3.0,
        "ping_ack_ttl_seconds": 30.0,
        "items": [{"item_id": "h1-a", "body": "A" * 100},
                  {"item_id": "h1-b", "body": "B" * 100}],
    })
    check("H1a HTTP 200 且整批 sent", st == 200 and h1a["batch_status"] == "sent",
          f"status={st} body={json.dumps(h1a, ensure_ascii=False)[:300]}")
    if st == 200:
        conn_no_a = h1a["connection"]["connection_no"]
        first_stream = h1a["items"][0]["stream_id"]
        # 冷池时首批必须探活；暖池（如本脚本重复运行）且 ACK 仍有效时可直接复用。
        if not h1a["connection"]["reused"]:
            check("H1a 冷池首批等待探活且 PING ACK 匹配",
                  h1a["probe"]["waited_for_probe"] is True
                  and h1a["probe"]["ping_ack_matched"] is True,
                  json.dumps(h1a["probe"], ensure_ascii=False))
        else:
            check("H1a 暖池首批凭有效 ACK 直接复用（不探活）",
                  h1a["probe"]["waited_for_probe"] is False,
                  json.dumps(h1a["probe"], ensure_ascii=False))
        check("H1a 两项流号连续奇数且均 sent/200",
              [i["stream_id"] for i in h1a["items"]] == [first_stream, first_stream + 2]
              and first_stream % 2 == 1
              and all(i["status"] == "sent" and i["receipt_http_status"] == 200
                      for i in h1a["items"]),
              json.dumps(h1a["items"], ensure_ascii=False))

        b_h1b = f"selftest-H1b-{uuid.uuid4().hex[:8]}"
        st, h1b = http("POST", ci, {
            "batch_id": b_h1b, "probe_timeout_seconds": 3.0,
            "ping_ack_ttl_seconds": 30.0,
            "items": [{"item_id": "h1-c", "body": "C" * 100},
                      {"item_id": "h1-d", "body": "D" * 100},
                      {"item_id": "h1-e", "body": "E" * 100}],
        })
        expected_b = [first_stream + 4, first_stream + 6, first_stream + 8]
        check("H1b 复用同一连接且 ACK 有效期内不再探活",
              st == 200 and h1b["connection"]["connection_no"] == conn_no_a
              and h1b["connection"]["reused"] is True
              and h1b["probe"]["waited_for_probe"] is False,
              json.dumps(h1b.get("connection"), ensure_ascii=False))
        check("H1b 流号在同连接内接续（跨批次不重置）",
              [i["stream_id"] for i in h1b["items"]] == expected_b
              and h1b["status_counts"] == {"sent": 3, "not_sent": 0,
                                            "pending_verification": 0},
              json.dumps(h1b["items"], ensure_ascii=False))
        # 新网关账本：两批 5 笔全部回执
        rows = ledger(args.new_admin, b_h1a) + ledger(args.new_admin, b_h1b)
        check("H1 新网关入账 5 笔且回执全发",
              len(rows) == 5 and all(e["receipt_sent"] == 1 for e in rows),
              f"rows={len(rows)}")
    else:
        conn_no_a = None

    # H2 ttl=0 每次重新探活
    st, h2a = http("POST", ci, {
        "batch_id": f"selftest-H2a-{uuid.uuid4().hex[:8]}",
        "probe_timeout_seconds": 3.0, "ping_ack_ttl_seconds": 0,
        "items": [{"item_id": "h2-a", "body": "a"}]})
    st, h2b = http("POST", ci, {
        "batch_id": f"selftest-H2b-{uuid.uuid4().hex[:8]}",
        "probe_timeout_seconds": 3.0, "ping_ack_ttl_seconds": 0,
        "items": [{"item_id": "h2-b", "body": "b"}]})
    check("H2 ttl=0 两批都等待探活但仍复用同连接",
          h2a["probe"]["waited_for_probe"] is True
          and h2b["probe"]["waited_for_probe"] is True
          and h2b["connection"]["reused"] is True
          and h2a["connection"]["connection_no"] == h2b["connection"]["connection_no"],
          json.dumps([h2a["probe"], h2b["probe"]], ensure_ascii=False))

    # H3 发送前连不上 => not_sent
    st, h3 = http("POST", ci, {
        "batch_id": f"selftest-H3-{uuid.uuid4().hex[:8]}",
        "target_h2_url": "http://127.0.0.1:9",
        "probe_timeout_seconds": 1.0,
        "items": [{"item_id": "h3-x", "body": "x"},
                  {"item_id": "h3-y", "body": "y"}]})
    check("H3 不可达目标整批 not_sent 且无流号",
          st == 200 and h3["batch_status"] == "not_sent"
          and all(i["status"] == "not_sent" and i["stream_id"] is None
                  for i in h3["items"])
          and h3["status_counts"]["not_sent"] == 2,
          json.dumps(h3, ensure_ascii=False)[:400])

    # H4 发送开始后断线
    st, armed = http("POST", f"{args.new_admin}/admin/fault/arm",
                     {"mode": "disconnect_after_receipts",
                      "drop_after_stream_id": 1})
    check("H4 武装新网关 disconnect_after_receipts", st == 200, str(armed))
    b_h4 = f"selftest-H4-{uuid.uuid4().hex[:8]}"
    st, h4 = http("POST", ci, {
        "batch_id": b_h4, "probe_timeout_seconds": 2.0,
        "items": [{"item_id": "h4-0", "body": "0" * 128},
                  {"item_id": "h4-1", "body": "1" * 128},
                  {"item_id": "h4-2", "body": "2" * 128}]})
    check("H4 批次 interrupted：首项回执保留、其余待核对、本批不重发",
          st == 200 and h4["batch_status"] == "interrupted"
          and h4["connection"]["healthy_after_batch"] is False,
          json.dumps(h4.get("connection"), ensure_ascii=False))
    if st == 200:
        m4 = item_map(h4)
        cut_stream = m4["h4-0"]["stream_id"]
        check("H4 h4-0 sent(200 回执保留) / h4-1,h4-2 pending_verification",
              m4["h4-0"]["status"] == "sent"
              and isinstance(cut_stream, int) and cut_stream % 2 == 1
              and m4["h4-0"]["receipt_http_status"] == 200
              and m4["h4-1"]["status"] == "pending_verification"
              and m4["h4-2"]["status"] == "pending_verification"
              and h4["status_counts"] == {"sent": 1, "not_sent": 0,
                                           "pending_verification": 2},
              json.dumps(h4["items"], ensure_ascii=False))
        rows = ledger(args.new_admin, b_h4)
        check("H4 新网关恰入账 1 笔且回执已发（到手回执与账本一致）",
              len(rows) == 1 and rows[0]["item_id"] == "h4-0"
              and rows[0]["receipt_sent"] == 1
              and rows[0]["stream_id"] == cut_stream,
              json.dumps([(e["item_id"], e["stream_id"], e["receipt_sent"])
                          for e in rows]))
    st, _ = http("POST", f"{args.new_admin}/admin/fault/reset")
    st, h4b = http("POST", ci, {
        "batch_id": f"selftest-H4b-{uuid.uuid4().hex[:8]}",
        "items": [{"item_id": "h4-ok", "body": "ok" * 32}]})
    check("H4b 故障复位后自动换新连接且整批 sent（流号从 1 重新开始）",
          st == 200 and h4b["batch_status"] == "sent"
          and h4b["connection"]["connection_no"] != h4["connection"]["connection_no"]
          and h4b["items"][0]["stream_id"] == 1
          and h4b["items"][0]["status"] == "sent",
          json.dumps(h4b.get("connection"), ensure_ascii=False))

    # 池快照：故障后旧连接已摘除，当前持有一条健康连接
    st, pool = http("GET", f"{args.api_base}/api/v1/ci/pool")
    check("H 连接池快照可查且持有 1 条健康连接",
          st == 200 and len(pool["pool"]) == 1 and pool["pool"][0]["healthy"] is True,
          json.dumps(pool, ensure_ascii=False))

    print("\n" + "=" * 70)
    print(f"自测结果: {PASS} 通过, {FAIL} 失败")
    if FAIL:
        print("失败项:")
        for f in FAILURES:
            print(f"  - {f}")
        return 1
    print("全部关键功能断言通过 ✅")
    return 0


if __name__ == "__main__":
    sys.exit(main())
