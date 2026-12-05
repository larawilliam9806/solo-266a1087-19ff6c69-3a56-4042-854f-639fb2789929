"""确定性的演示批次：5 个构建结果，正文大小受控，合计约 5 KiB（< 32 KiB）。

大小设计（字节）：512 / 768 / 1024 / 900 / 1800。
在 hold_goaway + goaway_last_index=2（GOAWAY last stream=5）时：
  - 前 3 项（流 1/3/5）已被旧网关入账但回执被扣 -> 待核对；
  - 后 2 项（流 7/9，正文 900/1800）流号 > 5 -> 可补送。
默认预算 1200：900 的第 4 项装下，1800 的第 5 项装不下 -> 单列。
"""

from __future__ import annotations

import json
import uuid

from .models import DemoRequest, ItemIn, RelayRequest, ScenarioSpec

DEMO_ITEM_IDS = [f"build-{i:03d}" for i in range(1, 6)]
DEMO_SIZES = [512, 768, 1024, 900, 1800]


def make_report_body(item_id: str, target_bytes: int, sequence: int) -> str:
    obj = {
        "report_type": "ci_build_result",
        "item_id": item_id,
        "build_id": f"build-{item_id}",
        "sequence": sequence,
        "status": "success",
        "branch": "main",
        "commit": "97bbec7",
        "duration_ms": 1200 + sequence * 137,
        "tests": {"total": 120 + sequence * 7, "passed": 120 + sequence * 7,
                  "failed": 0, "skipped": 2},
        "artifacts": [{"name": "app.tar.gz", "sha256": "0" * 64, "bytes": 1048576}],
        "message": "demo build result for HTTP/2 gateway cutover reconciliation",
        "padding": "",
    }
    body = json.dumps(obj, ensure_ascii=False, separators=(",", ":"))
    current = len(body.encode("utf-8"))
    if current > target_bytes:
        raise ValueError(
            f"demo 基础正文 {current} 字节已超过目标 {target_bytes}"
        )
    # padding 是纯 ASCII，每加 1 个字符正文恰好增加 1 字节。
    obj["padding"] = "x" * (target_bytes - current)
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


def build_demo_request(demo: DemoRequest) -> RelayRequest:
    items = [
        ItemIn(
            item_id=item_id,
            body=make_report_body(item_id, size, seq + 1),
            content_type="application/json",
        )
        for seq, (item_id, size) in enumerate(zip(DEMO_ITEM_IDS, DEMO_SIZES))
    ]
    scenario = ScenarioSpec(
        mode=demo.scenario,
        goaway_last_index=demo.goaway_last_index
        if demo.scenario == "hold_goaway"
        else None,
        drop_after_index=demo.drop_after_index
        if demo.scenario == "disconnect"
        else None,
    )
    return RelayRequest(
        batch_id=demo.batch_id
        or f"demo-{demo.scenario}-{uuid.uuid4().hex[:8]}",
        items=items,
        budget_bytes=demo.budget_bytes,
        scenario=scenario,
    )


def demo_body_sizes() -> list[int]:
    return list(DEMO_SIZES)
