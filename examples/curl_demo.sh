#!/usr/bin/env bash
# 可运行的 curl 示例：覆盖三种断连场景、预算装箱、入账查询与手动故障注入。
# 前置：docker compose up --build（默认端口见 docker-compose.yml）
set -euo pipefail

BASE="${BASE:-http://localhost:18080}"
OLD_ADMIN="${OLD_ADMIN:-http://localhost:18444}"
NEW_ADMIN="${NEW_ADMIN:-http://localhost:18445}"

echo "== 0. 健康检查 =="
curl -sS "$BASE/healthz" | python3 -m json.tool

echo
echo "== 1. 一键演示：扣回执 + GOAWAY(last=5)，预算 1200 =="
# 内置 5 项（流 1/3/5/7/9，正文 512/768/1024/900/1800）。
# 预期：build-001..003 待核对；build-004(流7,900B) 补送；build-005(流9,1800B) 预算装不下。
curl -sS -X POST "$BASE/api/v1/relay/demo" \
  -H 'Content-Type: application/json' \
  -d '{"budget_bytes": 1200, "scenario": "hold_goaway", "goaway_last_index": 2, "drop_after_index": 1}' \
  | python3 -m json.tool

echo
echo "== 2. 预算放宽到 4096：流 7/9 两项都补送，resend_body_bytes=2700 =="
curl -sS "$BASE/api/v1/relay/demo?budget_bytes=4096&scenario=hold_goaway&goaway_last_index=2" \
  | python3 -c 'import sys,json; r=json.load(sys.stdin); print("resend_body_bytes=",r["resend_body_bytes"]); print([(i["item_id"],i["original_stream_id"],i["status"]) for i in r["items"]])'

echo
echo "== 3. 旧网关直接断开、无 GOAWAY：5 项全部待核对 =="
curl -sS -X POST "$BASE/api/v1/relay/demo" \
  -H 'Content-Type: application/json' \
  -d '{"budget_bytes": 4096, "scenario": "disconnect", "drop_after_index": 1}' \
  | python3 -c 'import sys,json; r=json.load(sys.stdin); print("goaway=",r["old_connection"]["goaway_received"], "reason=",r["old_connection"]["disconnect_reason"]); print([(i["item_id"],i["status"]) for i in r["items"]])'

echo
echo "== 4. 旧网关正常：全部收到回执 =="
curl -sS "$BASE/api/v1/relay/demo?budget_bytes=4096&scenario=normal" \
  | python3 -c 'import sys,json; r=json.load(sys.stdin); print([(i["item_id"],i["status"]) for i in r["items"]]); print("resend_body_bytes=",r["resend_body_bytes"])'

echo
echo "== 5. 查询旧网关账本（最近 10 笔） =="
curl -sS "$OLD_ADMIN/admin/ledger?limit=10" | python3 -m json.tool

echo
echo "== 6. 手动武装故障 / 查看故障状态 / 复位 =="
curl -sS -X POST "$OLD_ADMIN/admin/fault/arm" -H 'Content-Type: application/json' \
  -d '{"mode":"hold_goaway","goaway_last_stream_id":5}' | python3 -m json.tool
curl -sS "$OLD_ADMIN/admin/fault" | python3 -m json.tool
curl -sS -X POST "$OLD_ADMIN/admin/fault/reset" | python3 -m json.tool

echo
echo "== 7. 直接用 curl 走 h2c 上报一笔到旧网关（需 curl 支持 HTTP/2  prior knowledge） =="
curl -sS --http2-prior-knowledge -X POST "http://localhost:18443/v1/build-reports" \
  -H 'Content-Type: application/json' \
  -H 'x-batch-id: curl-manual' \
  -H 'x-item-id: curl-item-1' \
  --data '{"item_id":"curl-item-1","status":"success"}' | python3 -m json.tool || true

echo
echo "== 8. CI 连续批次接口 /api/v1/ci/batch：第一批新建连接并 PING 探活 =="
# 正文合计 <= 32 KiB；probe_timeout_seconds / ping_ack_ttl_seconds 均可配置。
curl -sS -X POST "$BASE/api/v1/ci/batch" -H 'Content-Type: application/json' \
  -d '{"batch_id":"curl-ci-1","probe_timeout_seconds":3.0,"ping_ack_ttl_seconds":30.0,
       "items":[{"item_id":"ci-a","body":"{\"build\":\"a\"}"},
                {"item_id":"ci-b","body":"{\"build\":\"b\"}"}]}' \
  | python3 -c 'import sys,json;r=json.load(sys.stdin);print("conn#",r["connection"]["connection_no"],"reused=",r["connection"]["reused"],"waited_probe=",r["probe"]["waited_for_probe"]);print([(i["item_id"],i["stream_id"],i["status"]) for i in r["items"]])'

echo
echo "== 9. 第二批复用同一条连接：ACK 有效期内不再探活，流号接续 (5,7) =="
curl -sS -X POST "$BASE/api/v1/ci/batch" -H 'Content-Type: application/json' \
  -d '{"batch_id":"curl-ci-2","probe_timeout_seconds":3.0,"ping_ack_ttl_seconds":30.0,
       "items":[{"item_id":"ci-c","body":"{\"build\":\"c\"}"},
                {"item_id":"ci-d","body":"{\"build\":\"d\"}"}]}' \
  | python3 -c 'import sys,json;r=json.load(sys.stdin);print("conn#",r["connection"]["connection_no"],"reused=",r["connection"]["reused"],"waited_probe=",r["probe"]["waited_for_probe"]);print([(i["item_id"],i["stream_id"],i["status"]) for i in r["items"]])'

echo
echo "== 10. 连接池快照（连接编号 / 健康 / 最近 PING RTT / 下一可用流号） =="
curl -sS "$BASE/api/v1/ci/pool" | python3 -m json.tool

echo
echo "== 11. 发送前连不上：整批 not_sent（目标指向拒绝连接的端口） =="
curl -sS -X POST "$BASE/api/v1/ci/batch" -H 'Content-Type: application/json' \
  -d '{"batch_id":"curl-ci-dead","target_h2_url":"http://127.0.0.1:9",
       "probe_timeout_seconds":1.0,
       "items":[{"item_id":"x","body":"x"},{"item_id":"y","body":"y"}]}' \
  | python3 -c 'import sys,json;r=json.load(sys.stdin);print("batch_status=",r["batch_status"]);print([(i["item_id"],i["status"],i["stream_id"]) for i in r["items"]])'

echo
echo "== 12. 发送开始后断线：武装新网关“回执后硬断开”，保留回执+其余待核对 =="
curl -sS -X POST "$NEW_ADMIN/admin/fault/arm" -H 'Content-Type: application/json' \
  -d '{"mode":"disconnect_after_receipts","drop_after_stream_id":1}' | python3 -m json.tool
curl -sS -X POST "$BASE/api/v1/ci/batch" -H 'Content-Type: application/json' \
  -d '{"batch_id":"curl-ci-cut","probe_timeout_seconds":2.0,
       "items":[{"item_id":"cut-0","body":"0000"},
                {"item_id":"cut-1","body":"1111"},
                {"item_id":"cut-2","body":"2222"}]}' \
  | python3 -c 'import sys,json;r=json.load(sys.stdin);print("batch_status=",r["batch_status"],"healthy=",r["connection"]["healthy_after_batch"]);print([(i["item_id"],i["stream_id"],i["status"]) for i in r["items"]])'
# 复位后下一批自动换新连接（连接编号 +1，流号从 1 重新开始）
curl -sS -X POST "$NEW_ADMIN/admin/fault/reset" | python3 -m json.tool
curl -sS -X POST "$BASE/api/v1/ci/batch" -H 'Content-Type: application/json' \
  -d '{"batch_id":"curl-ci-after","items":[{"item_id":"ok-0","body":"abcd"}]}' \
  | python3 -c 'import sys,json;r=json.load(sys.stdin);print("new conn#",r["connection"]["connection_no"],"stream=",r["items"][0]["stream_id"],"status=",r["items"][0]["status"])'

echo
echo "全部示例请求完成。"
