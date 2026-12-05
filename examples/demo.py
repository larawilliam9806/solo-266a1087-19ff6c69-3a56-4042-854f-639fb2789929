#!/usr/bin/env python3
"""可运行的联调 API 示例：调用 /api/v1/relay/demo 并打印判定结果与入账记录。

前置：`docker compose up --build`（或 bash scripts/run_local.sh）。

用法：
  python3 examples/demo.py                      # hold_goaway + 预算 1200
  python3 examples/demo.py --budget 4096        # 预算充足，两个可补送项都送出
  python3 examples/demo.py --scenario disconnect # 旧网关直接断开、无 GOAWAY
  python3 examples/demo.py --scenario normal     # 旧网关正常，全部有回执

仅使用 Python 标准库，直接 `python3 examples/demo.py` 即可（无需安装依赖）。
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.parse
import urllib.request


def http_json(url: str, payload: dict | None = None, timeout: float = 30.0):
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method="POST" if payload is not None else "GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def print_line(char: str = "-", n: int = 78) -> None:
    print(char * n)


def main() -> int:
    ap = argparse.ArgumentParser(description="CI HTTP/2 换版补送联调示例")
    ap.add_argument("--base", default="http://localhost:18080", help="relay-api 地址")
    ap.add_argument("--old-admin", default="http://localhost:18444", help="旧网关管理 API")
    ap.add_argument("--new-admin", default="http://localhost:18445", help="新网关管理 API")
    ap.add_argument("--budget", type=int, default=1200, help="补送正文字节预算")
    ap.add_argument("--scenario",
        choices=["hold_goaway", "disconnect", "normal"],
        default="hold_goaway",
    )
    ap.add_argument("--json", action="store_true", help="只输出原始 JSON 响应")
    args = ap.parse_args()

    print_line("=")
    print(f"调用联调 API: {args.base}/api/v1/relay/demo")
    print(f"场景={args.scenario}  补送预算={args.budget} 字节")
    print_line("=")

    query = urllib.parse.urlencode(
        {
            "budget_bytes": args.budget,
            "scenario": args.scenario,
            "goaway_last_index": 2,
            "drop_after_index": 1,
        }
    )
    try:
        result = http_json(f"{args.base}/api/v1/relay/demo?{query}")
    except Exception as exc:  # noqa: BLE001
        print(f"[ERROR] 调用联调 API 失败: {exc!r}", file=sys.stderr)
        print("请确认已启动: docker compose up --build", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0

    old_conn = result["old_connection"]
    print(f"批次号: {result['batch_id']}  首批正文合计: {result['limits']['initial_batch_bytes']} B")
    print(
        f"旧连接: GOAWAY={old_conn['goaway_received']} "
        f"last_stream_id={old_conn['goaway_last_stream_id']} "
        f"断开原因={old_conn['disconnect_reason']} "
        f"已回执流={old_conn['receipted_stream_ids']}"
    )
    nc = result.get("new_connection", {})
    print(
        f"新连接: opened={nc.get('opened')} "
        f"receipted={nc.get('receipted_stream_ids')} "
        f"断开原因={nc.get('disconnect_reason')}"
    )
    print(f"实际补送正文字节数 resend_body_bytes = {result['resend_body_bytes']}")
    print_line("-")
    print(f"{'item_id':<12}{'原流号':>6}{'正文B':>8}  状态 / 说明")
    for it in result["items"]:
        extra = ""
        if it["receipt"]:
            extra = f" 回执HTTP {it['receipt']['http_status']} ledger={it['receipt']['body'].get('ledger_id') if isinstance(it['receipt']['body'], dict) else '?'}"
        if it["resend"]:
            extra = f" 补送流号={it['resend']['stream_id']} 新ledger={it['resend']['receipt'].get('ledger_id') if isinstance(it['resend']['receipt'], dict) else '?'} (HTTP {it['resend']['receipt_http_status']})"
        if it["defer_reason"]:
            extra = f" 剩余预算检查点={it.get('remaining_budget_at_check')} B"
        if it["error"]:
            extra = f" 错误={it['error']}"
        print(
            f"{it['item_id']:<12}{it['original_stream_id']:>6}{it['body_bytes']:>8}  "
            f"[{it['status']}] {it['status_zh']} ({it['classification_reason']}){extra}"
        )

    print_line("-")
    print("状态统计:", json.dumps(result["status_counts"], ensure_ascii=False))
    if result["pending_verification"]:
        print("待核对清单:")
        for p in result["pending_verification"]:
            print(f"  - {p['item_id']} 原流号={p['original_stream_id']} {p['body_bytes']}B 原因={p['reason']}")
    if result["deferred_for_ci"]:
        print("预算装不下、单列供 CI 补交:")
        for d in result["deferred_for_ci"]:
            print(f"  - {d['item_id']} 原流号={d['original_stream_id']} {d['body_bytes']}B")
    print("后续动作:")
    for act in result["next_actions"]:
        print(f"  * {act}")

    # 查网关账本，证明“每受理一项入账一笔”。
    batch_id = result["batch_id"]
    for name, admin in (("旧网关", args.old_admin), ("新网关", args.new_admin)):
        try:
            led = http_json(
                f"{admin}/admin/ledger?batch_id={urllib.parse.quote(batch_id)}&limit=100"
            )
            print_line("-")
            print(f"{name}入账记录（batch={batch_id}）: {led['count']} 笔")
            for e in led["entries"]:
                print(
                    f"  ledger#{e['id']} item={e['item_id']} stream={e['stream_id']} "
                    f"bytes={e['body_bytes']} mode={e['scenario_mode']} "
                    f"回执已发={bool(e['receipt_sent'])}"
                )
        except Exception as exc:  # noqa: BLE001
            print(f"[warn] 查询{name}账本失败: {exc!r}")

    print_line("=")
    print("完整 JSON 可加 --json 输出（如需）；本示例结束。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
