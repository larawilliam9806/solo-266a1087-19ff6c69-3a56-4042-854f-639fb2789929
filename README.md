# CI HTTP/2 构建结果换版断连：安全补送联调环境

CI 经 HTTP/2（h2c）向本地网关上报构建结果。网关换版断连后，需要依据
**回执**、**GOAWAY 的 last stream id** 与**调用方设定的正文字节预算**，
判断每一项能否安全补送，并把“装不下”的项单列给 CI 后续补交。

本仓库用 **FastAPI + h2** 实现整套联调 API 与带入账账本的本地网关，
提供 Docker Compose 一键启动和可直接运行的 API 示例 / 自测脚本。

---

## 1. 需求规则 → 实现映射

| 需求 | 实现 |
| --- | --- |
| CI 经 HTTP/2 上报，一批正文合计 ≤ 32 KiB，先走同一条连接 | 联调 API 对首批 `sum(len(body.encode()))` 做 `32768` 校验；整批在**一条** h2 连接上按顺序开流（客户端流号 `1,3,5,…`） |
| 网关每受理一项就入账一笔 | 网关 h2 服务每完整收到一条流（END_STREAM）即向 SQLite `ledger_entries` 写一笔，与是否回回执无关 |
| 旧网关可扣住回执再发 GOAWAY 并断开 | 故障模式 `hold_goaway`：入账但不发任何回执，处理到 `goaway_last_stream_id` 对应流后发 `GOAWAY(last_stream_id=…, NO_ERROR)` 并关闭 |
| 旧网关也可直接断开 | 故障模式 `disconnect`：入账到 `drop_after_stream_id` 对应流后，`SO_LINGER=0` 硬关闭（RST/EOF），**不发 GOAWAY** |
| 新连接正常收件 | `gateway-new` 为 normal 网关；补送只发往新网关的一条新连接 |
| 已收到回执的保留结果 | 收到 2xx 且流正常结束 → `acknowledged`，携带回执 HTTP 状态与网关 `ledger_id` |
| 未确认且流号 > GOAWAY 最后流号才可补送，其他标待核对 | 严格判定 `original_stream_id > goaway_last_stream_id` → 可补送候选；`≤`（含相等边界）→ `pending_verification`，原因 `unconfirmed_stream_at_or_below_goaway_last` |
| 没收到 GOAWAY 时未确认全列待核对 | `goaway_last_stream_id is None`（EOF/RST/超时/协议错误）→ 全部 `pending_verification`，原因 `no_goaway_received` |
| 按调用方正文字节预算走新连接补送；装不下的单列；能装下的继续送 | 候选按原流序做预算装箱（默认 `greedy_skip`）；选中项在**一条新连接**上补送；装不下的进 `deferred_for_ci`；返回 `resend_body_bytes` |
| 返回各项原流号和状态、实际补送正文字节数 | 响应 `items[].original_stream_id / status` 与顶层 `resend_body_bytes`（以新连接 2xx 回执确认的正文合计为准） |
| **CI 连续批次省建连：每批 ≤32 KiB，连续几批沿同一条 h2 连接发往新网关** | `POST /api/v1/ci/batch`：进程级连接池按目标复用一条连接，流号在连接内跨批次递增（`1,3,5,…`），整批仍做 32768 字节校验 |
| **复用前确认匹配且仍有效的 PING ACK；等待时限与 ACK 有效期可配** | 复用前校验 PING opaque token 匹配且 `now-last_ack ≤ ping_ack_ttl_seconds`；否则发 PING 并在 `probe_timeout_seconds` 内等匹配 ACK（两者请求级/环境变量可配，`ttl=0` 强制每批探活） |
| **探活失败换连接；连不上整批标未发送** | 旧连接探活失败即摘除并新建一条再探活；仍连不上/探活失败 → 批次 `not_sent`，逐项 `not_sent` 且不分配流号 |
| **本批开始发送后断线：保留到手回执，其余待核对，本批不重发** | 批次 `interrupted`：已收 2xx 的项保留 `sent`+回执+实际流号，其余 `pending_verification`（附断线原因），故障连接摘除，下一批自动新建 |
| **返回连接编号、是否等过探活、逐项回执状态与实际流号** | 响应 `connection.connection_no/reused`、`probe.waited_for_probe/attempts`、`items[].stream_id/status/receipt`，另有 `GET /api/v1/ci/pool` 池快照 |
| Docker Compose 启动 + 可运行 API 示例 | `docker-compose.yml`（3 服务）+ `examples/demo.py`、`examples/ci_batch_demo.py`、`examples/curl_demo.sh`、`examples/selftest.py` |

### 单项状态码（稳定契约，CI 可按字符串判断）

| status | 含义 |
| --- | --- |
| `acknowledged` | 首连接已收到 2xx 回执，结果保留，不参与补送 |
| `pending_verification` | 待核对：无 GOAWAY，或流号 ≤ GOAWAY last；**不会自动补送**（旧网关可能已入账） |
| `resent` | 流号大于 GOAWAY last、预算装下，已在新连接补送并收到新回执 |
| `budget_deferred` | 可安全补送但超出调用方预算，单列 `deferred_for_ci` 供 CI 补交 |
| `resend_failed` | 已尝试新连接补送但未拿到回执/连接失败，需重试或核对 |

---

## 2. 架构与端口

```
                         Docker Compose / 本地进程
┌──────────────────────────────┐
│  CI / 示例脚本 / 自测          │
│  examples/demo.py             │
│  examples/curl_demo.sh        │
│  examples/selftest.py         │
└───────────────┬──────────────┘
                │ HTTP/JSON
                ▼
┌──────────────────────────────┐        h2c (一条连接, 流 1/3/5/…)
│  relay-api  FastAPI :8080    │ ───────────────────────────────► ┌─────────────────────┐
│  /api/v1/relay/run           │                                   │ gateway-old (旧版)   │
│  h2 客户端：判定+预算+补送     │                                   │  h2  :8443 (宿主18443)│
└───────┬──────────────┬───────┘                                   │  admin:8444 (宿主18444)│
        │ admin HTTP   │ h2c 新连接（补送）                         │  SQLite ledger-old   │
        │ 武装故障/查账  ▼                                           │  故障注入 hold/disconnect│
        │        ┌──────────────────────────────────────────► ┌─────┴─────────────────────┐
        │        │                                             │ gateway-new (新版, normal) │
        └────────┴──────────────────────────────────────────► │  h2  :8443 (宿主18446)     │
                 admin 查询/代理 ◄─────────────────────────────│  admin:8444 (宿主18445)     │
                                                              │  SQLite ledger-new         │
                                                              └────────────────────────────┘
```

| 服务 | 容器内端口 | 宿主机端口 | 说明 |
| --- | --- | --- | --- |
| `relay-api` | 8080 | **18080** | 联调 API（FastAPI，Swagger：`http://localhost:18080/docs`） |
| `gateway-old` h2 | 8443 | **18443** | 旧网关 HTTP/2 h2c 上报口（curl 需 `--http2-prior-knowledge`） |
| `gateway-old` admin | 8444 | **18444** | 旧网关入账查询 + 故障注入（FastAPI） |
| `gateway-new` h2 | 8443 | **18446** | 新网关 h2c 补送目标 |
| `gateway-new` admin | 8444 | **18445** | 新网关入账查询 |

> 联调环境使用 **h2c 明文 HTTP/2（prior knowledge）**，不做 TLS，便于本地脚本与 curl 直连；生产链路应替换为 TLS/ALPN。

---

## 3. 目录结构

```
.
├── docker-compose.yml          # 三服务编排（old / new 网关 + relay-api）
├── gateway/                    # 本地网关（h2 原生 HTTP/2 服务 + FastAPI 管理端）
│   ├── Dockerfile
│   ├── requirements.txt
│   └── gateway_pkg/
│       ├── main.py             # 进程入口：同时启动 h2 端口与 FastAPI admin
│       ├── h2_server.py        # h2 帧级服务：逐笔入账、回执扣留、GOAWAY/硬断开
│       ├── admin.py            # /admin/ledger、/admin/fault/* 等 FastAPI 接口
│       ├── ledger.py           # SQLite 入账账本（线程安全）
│       └── fault.py            # 故障状态（normal / hold_goaway / disconnect / disconnect_after_receipts）
├── relay/                      # 联调 API（FastAPI + h2 客户端编排）
│   ├── Dockerfile
│   ├── requirements.txt
│   └── relay_pkg/
│       ├── main.py             # uvicorn 入口
│       ├── api.py              # 路由：/relay/run、/ci/batch、/ci/pool、/demo、账本代理
│       ├── orchestrator.py     # 首连接→判定→预算装箱→新连接补送→响应组装
│       ├── ci_orchestrator.py  # CI 连续批次：探活→连接复用→整批发送→断连语义
│       ├── connection_pool.py  # h2 连接池（按目标复用，PING ACK 校验，编号/摘除）
│       ├── ci_models.py        # /ci/batch 请求/响应模型（探活时限/ACK 有效期可配）
│       ├── h2_session.py       # h2 客户端会话：流号/回执/GOAWAY/断连原因/PING 探活
│       ├── core.py             # 纯逻辑：流号、32KiB 校验、分类、预算装箱
│       ├── demo.py             # 确定性 5 项演示批次（正文 512/768/1024/900/1800）
│       ├── models.py           # Pydantic 请求模型
│       └── admin_client.py     # 管理端 HTTP 调用（标准库 urllib）
├── examples/
│   ├── demo.py                 # 可运行示例客户端（仅标准库，中文可读输出）
│   ├── ci_batch_demo.py        # CI 连续批次示例：复用/探活/发送前后断连
│   ├── curl_demo.sh            # 12 段 curl 示例（含原生 h2c 直连与 /ci/batch）
│   └── selftest.py             # 57 项端到端断言 + 账本核对
├── tests/                      # pytest：38 项（纯逻辑 + 进程内真实 h2 全链路 + API + CI 连续批次）
└── scripts/
    ├── run_local.sh            # 无 Docker 时用本机 Python 起整套栈（端口同 Compose）
    └── stop_local.sh
```

---

## 4. Docker Compose 启动（推荐）

```bash
# 在仓库根目录
docker compose up --build
# 查看状态/日志
docker compose ps
docker compose logs -f relay-api gateway-old
```

三个服务均带 healthcheck；`relay-api` 等待两个网关健康后才启动。
启动后：

```bash
# 一键演示：hold_goaway（GOAWAY last stream=5）+ 预算 1200
python3 examples/demo.py

# 或跑完整 curl 示例（三种场景 + 账本查询 + 手动故障注入 + 原生 h2c）
bash examples/curl_demo.sh

# 关键功能端到端自测（默认端口与 Compose 映射一致）
python3 examples/selftest.py
```

`examples/demo.py` 只使用 Python 标准库，系统 Python 即可运行；它会打印
每项的原流号、状态、补送流号/账本号，并分别查询新旧网关的入账记录。

打开交互式文档：<http://localhost:18080/docs>。

### 停止与清理

```bash
docker compose down            # 停止容器（命名卷保留账本）
docker compose down -v         # 同时删除 ledger-old / ledger-new 数据卷
```

---

## 5. 联调 API 参考

### 5.1 `POST /api/v1/relay/run`（主接口，别名 `POST /relay/run`）

请求体：

```json
{
  "batch_id": "ci-build-20261204-001",
  "budget_bytes": 1200,
  "budget_policy": "greedy_skip",
  "arm_old_gateway": true,
  "scenario": {
    "mode": "hold_goaway",
    "goaway_last_index": 2
  },
  "items": [
    {"item_id": "build-001", "body": "{\"status\":\"success\", ...}", "content_type": "application/json"},
    {"item_id": "build-002", "body": "..."}
  ]
}
```

字段说明：

- `items[].body`：UTF-8 文本正文，字节数按 UTF-8 编码计算；`item_id` 批次内唯一。
- 首批所有正文合计 **≤ 32768 字节**，否则返回 `400`。
- `budget_bytes`：调用方设定的**补送正文字节预算**（只计正文，不含 HTTP/2 帧/头开销）。
- `budget_policy`：
  - `greedy_skip`（默认）：按原流号顺序逐项尝试，装下就送、扣减预算；装不下的单列并**继续**尝试后续更小的项（对应“能装下的继续送”）。
  - `strict_prefix`：首个装不下的项及其后所有候选一律列入待补交。
- `scenario.mode`：
  - `hold_goaway`：编排器先调用旧网关 `/admin/fault/arm`，`goaway_last_index`
    （0 基 item 下标，默认批次中部）换算为 `2*index+1` 的 GOAWAY last 流号；
  - `disconnect`：`drop_after_index`（默认 1，即受理前 2 项后硬断开）；
  - `normal`：旧网关正常收件（用于对照，全部应 `acknowledged`）。
- `arm_old_gateway=false` 时不自动武装故障（故障可由人工通过 admin API 设置）。
- `old_h2_url/new_h2_url/old_admin_url/new_admin_url` 可逐请求覆盖默认地址；
  容器内默认走 Compose 服务名，本地脚本默认走 `127.0.0.1` 映射端口（由环境变量注入）。

响应（节选，字段完整）：

```json
{
  "ok": true,
  "batch_id": "demo-hold_goaway-decb14a8",
  "scenario": "hold_goaway",
  "limits": {"initial_batch_max_bytes": 32768, "initial_batch_bytes": 5004},
  "budget": {
    "budget_bytes": 1200,
    "budget_policy": "greedy_skip",
    "candidate_bytes": 2700,
    "selected_count": 1,
    "deferred_count": 1,
    "packed_used_bytes": 900,
    "remaining_bytes": 300
  },
  "resend_body_bytes": 900,
  "resend_attempted_body_bytes": 900,
  "old_connection": {
    "target": "http://gateway-old:8443",
    "goaway_received": true,
    "goaway_last_stream_id": 5,
    "goaway_error_code": 0,
    "disconnect_reason": "goaway",
    "receipted_stream_ids": [],
    "unconfirmed_stream_ids": [1, 3, 5, 7, 9]
  },
  "new_connection": {
    "target": "http://gateway-new:8443",
    "opened": true,
    "receipted_stream_ids": [1],
    "disconnect_reason": null
  },
  "items": [
    {
      "item_id": "build-001", "index": 0, "body_bytes": 512,
      "original_stream_id": 1,
      "status": "pending_verification",
      "status_zh": "待核对",
      "classification_reason": "unconfirmed_stream_at_or_below_goaway_last",
      "receipt": null, "resend": null, "defer_reason": null, "error": null
    },
    {
      "item_id": "build-004", "index": 3, "body_bytes": 900,
      "original_stream_id": 7,
      "status": "resent",
      "classification_reason": "stream_above_goaway_last_stream_id",
      "receipt": null,
      "resend": {
        "stream_id": 1,
        "body_bytes": 900,
        "receipt_http_status": 200,
        "receipt": {"ok": true, "ledger_id": 9, "generation": "new", "item_id": "build-004"}
      }
    },
    {
      "item_id": "build-005", "index": 4, "body_bytes": 1800,
      "original_stream_id": 9,
      "status": "budget_deferred",
      "defer_reason": "body_exceeds_remaining_budget",
      "remaining_budget_at_check": 300
    }
  ],
  "status_counts": {
    "acknowledged": 0, "pending_verification": 3,
    "resent": 1, "budget_deferred": 1, "resend_failed": 0
  },
  "pending_verification": [
    {"item_id": "build-001", "original_stream_id": 1, "body_bytes": 512,
     "reason": "unconfirmed_stream_at_or_below_goaway_last"}
  ],
  "deferred_for_ci": [
    {"item_id": "build-005", "original_stream_id": 9, "body_bytes": 1800,
     "reason": "body_exceeds_remaining_budget",
     "remaining_budget_at_check": 300}
  ],
  "next_actions": ["存在待核对项：不要自动补送；请用 GET .../admin/ledger?batch_id=... 对账 ..."]
}
```

> `resend_body_bytes` 只统计在新连接上**拿到 2xx 回执**的补送正文；
> `resend_attempted_body_bytes` 是实际发出的候选正文合计（健康新网关下二者相等）。

### 5.2 一键演示 `POST|GET /api/v1/relay/demo`

内置 5 项确定性批次（正文 512/768/1024/900/1800 字节，合计 5004 B）：

```bash
# POST
curl -X POST http://localhost:18080/api/v1/relay/demo \
  -H 'Content-Type: application/json' \
  -d '{"budget_bytes":1200,"scenario":"hold_goaway","goaway_last_index":2}'

# GET（浏览器可直接打开）
curl "http://localhost:18080/api/v1/relay/demo?budget_bytes=4096&scenario=hold_goaway&goaway_last_index=2"
```

### 5.3 入账查询与故障管理（网关 admin，FastAPI）

```bash
# 按批次查旧网关账本（每受理一项一笔；含 body_sha256、正文、回执是否发出、故障模式）
curl "http://localhost:18444/admin/ledger?batch_id=demo-xxxx&limit=200"
curl "http://localhost:18444/admin/ledger/stats"

# 手动故障注入 / 查看 / 复位
curl -X POST http://localhost:18444/admin/fault/arm -H 'Content-Type: application/json' \
  -d '{"mode":"hold_goaway","goaway_last_stream_id":5}'
curl http://localhost:18444/admin/fault
curl -X POST http://localhost:18444/admin/fault/reset

# 也可经 relay-api 代理查询（只需暴露 18080 时）
curl "http://localhost:18080/api/v1/ledger?gateway=old&batch_id=..."
curl "http://localhost:18080/api/v1/gateways/new/health"
```

账本字段 `receipt_sent=0` 直观呈现“旧网关已入账但扣住回执”；
`detail.x_resend_of_stream` 记录补送项对应的原始流号。待核对项是否其实已被
旧网关受理，可直接用批次号查账核对——这正是“待核对”而不是“自动补送”的原因
（避免对可能已入账的项重复上报）。

### 5.4 `POST /api/v1/ci/batch`（CI 连续批次上报，别名 `POST /ci/batch`）

CI 连续上报几批构建结果时省掉每次建连开销：每调用一次提交**一批**报告
（正文合计 **≤ 32 KiB**，与主接口同一校验），连续批次沿**同一条到新网关的
HTTP/2 连接**依次开流发送。

请求体：

```json
{
  "batch_id": "ci-build-20261205-003",
  "probe_timeout_seconds": 3.0,
  "ping_ack_ttl_seconds": 30.0,
  "items": [
    {"item_id": "job-1", "body": "{\"status\":\"success\"}", "content_type": "application/json"},
    {"item_id": "job-2", "body": "..."}
  ]
}
```

字段说明：

- `items[].body`：UTF-8 文本，整批 `sum(len(body.encode())) ≤ 32768`，否则 `400`；
  `item_id` 批次内唯一。
- `probe_timeout_seconds`：**等待探活的时限**（秒，默认 `3.0`，范围 0.05–60），
  发 PING 后在该时限内等待 opaque data 匹配的 PING ACK。
- `ping_ack_ttl_seconds`：**ACK 有效期**（秒，默认 `30.0`，范围 0–3600）；
  连接上最近一次匹配 PING ACK 距今不超过该值才允许直接复用；传 `0` 表示
  每批复用前都必须重新探活。两者的进程级默认值也可用环境变量
  `CI_PROBE_TIMEOUT_SECONDS` / `CI_PING_ACK_TTL_SECONDS`（见 docker-compose）配置。
- `target_h2_url`：缺省走 `NEW_H2_URL`（新网关），可逐请求覆盖（联调/故障演练）。

连接复用与探活规则：

1. 池里没有可用连接，或连接已被 GOAWAY/EOF/RST 标记为不健康 → 新建连接，
   先 PING 探活通过才发送。
2. 连接健康且存在**匹配且仍在有效期内**的 PING ACK → 直接复用，
   响应 `probe.waited_for_probe=false`，本批不等待探活。
3. ACK 缺失或过期 → 在这条连接上发 PING 并按 `probe_timeout_seconds` 等匹配 ACK；
   探活失败（超时/EOF/RST/GOAWAY/协议错误）→ **摘除旧连接并新建一条**再探活；
   新连接仍连不上或探活失败 → **本批整批标记 `not_sent`**，不分配流号、不进入发送。
4. **本批开始发送后断线**：已经拿到的 2xx 入账回执保留（`sent`），其余项一律
   `pending_verification`（待核对），**本批不再重发**，故障连接被摘除；
   下一批自动新建连接。

响应（节选）：

```json
{
  "ok": true,
  "batch_id": "ci-build-20261205-003",
  "target": "http://gateway-new:8443",
  "batch_status": "sent",
  "limits": {"batch_max_bytes": 32768, "batch_bytes": 128, "item_count": 2},
  "connection": {
    "target": "http://gateway-new:8443",
    "connection_no": 1,
    "reused": true,
    "healthy_after_batch": true,
    "next_stream_id": 7,
    "last_ping_ack_rtt_seconds": 0.00045
  },
  "probe": {
    "waited_for_probe": false,
    "reused_existing_connection": true,
    "probe_timeout_seconds": 3.0,
    "ping_ack_ttl_seconds": 30.0,
    "ping_token": null,
    "ping_ack_matched": null,
    "rtt_seconds": null,
    "attempts": []
  },
  "items": [
    {"item_id": "job-1", "index": 0, "body_bytes": 32, "stream_id": 3,
     "status": "sent", "status_zh": "已发送并收到入账回执",
     "receipt_http_status": 200,
     "receipt": {"ok": true, "ledger_id": 18, "generation": "new", "...": "..."},
     "error": null}
  ],
  "status_counts": {"sent": 2, "not_sent": 0, "pending_verification": 0}
}
```

关键契约：

- `connection.connection_no`：**所用连接的编号**（池内单调递增；换连接后编号 +1），
  `connection.reused` 表示是否复用了已有连接；流号在**同一条连接内跨批次单调递增**
  （1, 3, 5, …，不重置），换新连接后从 1 重新开始。
- `probe.waited_for_probe`：**本批是否等过探活**；`probe.attempts` 给出每次
  探活/建连尝试的连接编号、阶段（`probe_existing`/`connect_new`/`probe_new`）、
  成败与失败原因，便于核对“失败后换连接”的过程。
- 批次级 `batch_status`：`sent`（全部拿到回执）/ `not_sent`（发送前失败，整批未发送）/
  `interrupted`（发送开始后断线，本批不重发）。
- 逐项 `status`：`sent`（已发送并收到 2xx 回执，含 `receipt` 与实际 `stream_id`）/
  `not_sent`（未发送，`stream_id=null`）/ `pending_verification`（待核对，附断线原因）。
- 调试接口 `GET /api/v1/ci/pool`：返回当前池内连接的编号、健康状态、最近 PING ACK
  时间/RTT、下一可用流号与已完成批次数。

最小调用示例：

```bash
# 第一批（冷启动：新建连接 + PING 探活）
curl -sS -X POST http://localhost:18080/api/v1/ci/batch \
  -H 'Content-Type: application/json' \
  -d '{"batch_id":"ci-1","items":[{"item_id":"a","body":"{\"k\":1}"}]}'

# 第二批（ACK 有效期内复用同连接，不再探活，流号接续）
curl -sS -X POST http://localhost:18080/api/v1/ci/batch \
  -H 'Content-Type: application/json' \
  -d '{"batch_id":"ci-2","items":[{"item_id":"b","body":"{\"k\":2}"}]}'

# 可运行的完整演示（复用 / ttl=0 每次探活 / 连不上 / 发送后断线）
python3 examples/ci_batch_demo.py
```

> 为演练“发送开始后断线”，网关新增故障模式
> `disconnect_after_receipts`：正常回回执，处理到 `drop_after_stream_id`
> 对应流（回执已发出）后无 GOAWAY 硬断开。可经
> `POST {new_admin}/admin/fault/arm` 武装，`/admin/fault/reset` 复位。

---

## 6. 演示批次的预期结果（已在本环境实测）

内置 5 项在 `hold_goaway, goaway_last_index=2`（GOAWAY last stream = 5）下：

| item | 原流号 | 正文 B | 旧网关是否入账 | 预算 1200 | 预算 4096 |
| --- | --- | --- | --- | --- | --- |
| build-001 | 1 | 512 | 是（回执扣住） | `pending_verification` | `pending_verification` |
| build-002 | 3 | 768 | 是（回执扣住） | `pending_verification` | `pending_verification` |
| build-003 | 5 | 1024 | 是（流号 == L，边界） | `pending_verification` | `pending_verification` |
| build-004 | 7 | 900 | 否（流 > L，协议上未处理） | `resent`（新流 1，`resend_body_bytes+=900`） | `resent`（新流 1） |
| build-005 | 9 | 1800 | 否 | `budget_deferred`（检查点剩余 300） | `resent`（新流 3，+1800） |
| **合计实际补送正文** | | | | **`resend_body_bytes=900`** | **`resend_body_bytes=2700`** |

- `disconnect, drop_after_index=1`：旧网关在流 1/3 入账 2 笔后 RST 断开，
  客户端无 GOAWAY（`disconnect_reason=reset`）→ **5 项全部 `pending_verification`**，
  `resend_body_bytes=0`；旧账本可查到那 2 笔。
- `normal`：5 项全部 `acknowledged`，旧账本 5 笔且 `receipt_sent=1`，补送 0。
- 边界：单条正文恰好 32768 字节可正常分片（h2 单 DATA 帧 ≤16384）并回执；
  32769 字节被 API 以 400 拒绝。

---

## 7. 无 Docker 的本地运行方式

```bash
# 1) 安装依赖（Python 3.11+；Docker 镜像内为 3.12）
python3 -m pip install -r gateway/requirements.txt -r relay/requirements.txt
# Debian 受 PEP 668 限制时可建 venv，或 pip install --target=<dir> 后用 PYTHONPATH 注入

# 2) 启动三进程（端口与 Compose 映射完全一致，数据在 .localdata/）
bash scripts/run_local.sh

# 3) 自测 / 示例
python3 examples/selftest.py
python3 examples/demo.py --budget 4096
python3 examples/ci_batch_demo.py
bash examples/curl_demo.sh

# 4) 停止
bash scripts/stop_local.sh
```

---

## 8. 自测与验证结果

本仓库交付前在构建沙箱内实际执行了以下验证（该沙箱**没有 Docker 守护进程**，
因此 Compose 本身未在沙箱内运行；改用与容器完全相同的模块入口和锁定依赖版本
直接拉起三进程验证）：

1. **`pytest tests/`：38 passed**
   - `test_core_logic.py`（13）：流号奇偶递增、32KiB 边界、GOAWAY 分类矩阵
     （含 `sid == last` 边界）、预算装箱（全装/零预算/跳过后续小项/严格前缀/
     检查点余量）、故障武装参数换算、越界报错。
   - `test_orchestrator_e2e.py`（7）：进程内启动**真实 h2 网关 + 真实 FastAPI admin**，
     覆盖 hold_goaway 预算分裂、预算充足全补、disconnect 全待核对、normal 全回执、
     32769 拒绝、恰好 32768 分片、L=流1 边界贪心。
   - `test_ci_batch_e2e.py`（12）：**CI 连续批次**——连续多批同连接复用且第二批
     不探活、流号跨批次接续、`ttl=0` 每批强制探活、探活参数可配、连不上整批
     `not_sent`、池化连接探活失败自动换新连接、TCP 连上即断时探活失败整批未发送、
     发送后断线保留首项回执/其余待核对/本批不重发且后续自动换新连接、GOAWAY
     中断全待核对、32KiB 与重复 item_id 校验、PING ACK 有效期纯逻辑、流号分配。
   - `test_api.py`（6）：FastAPI TestClient 验证全部路由、GET/POST demo、账本代理、
     400/422，以及 `/api/v1/ci/batch` 的复用/池快照/32KiB 拒绝。
2. **`python3 examples/selftest.py`（对 `run_local.sh` 拉起的独立进程栈）：
   57 通过 / 0 失败**，包含 A–H 八组场景与新旧 SQLite 账本逐笔核对；H 组专门
   覆盖连接复用、`ttl=0` 重新探活、发送前连不上 `not_sent`、发送后断线
   （回执保留 + 待核对 + 自动换连接）与连接池快照。脚本可对同一常驻进程
   **重复运行**（暖池）并保持全绿。
3. **`python3 examples/ci_batch_demo.py`：四段演示全部断言通过**，实测输出包含
   同连接编号复用、第二批 `waited_for_probe=false`、流号接续、`ttl=0` 重新探活、
   不可达目标整批 `not_sent`、`disconnect_after_receipts` 下首项 `sent`/其余
   `pending_verification`、复位后新连接编号 +1 且流号从 1 重新开始。
4. **`bash examples/curl_demo.sh`：退出码 0**；12 段示例（含 8–12 段 `/ci/batch`
   复用、池快照、`not_sent`、发送后断线）输出符合预期；末段
   `curl --http2-prior-knowledge` 直连旧网关 normal 模式拿到 200 与 `ledger_id`。
5. `examples/demo.py` 中文可读输出与 `--json` 输出均正常；
   `python -m compileall` 全部通过；`docker-compose.yml` 经 YAML 解析、
   服务/端口/卷/探活环境变量结构正确。

---

## 9. 已实现 / 已验证 / 未完成与限制

### 已实现

- 帧级 h2 网关（h2 4.1.0）：逐笔 SQLite 入账、normal 回执、
  `hold_goaway`（扣回执 + 精确 last stream GOAWAY + 关闭）、
  `disconnect`（无 GOAWAY 硬断开）、
  `disconnect_after_receipts`（回执发出后硬断开，演练发送中断线语义）。
- 网关 FastAPI 管理端：故障武装/复位（四种模式）、账本多条件查询、统计、健康检查。
- FastAPI 联调 API：`/api/v1/relay/run` 完整编排、`/api/v1/relay/demo`
  （POST+GET）、账本/网关健康代理、CORS、OpenAPI 文档。
- **CI 连续批次接口 `/api/v1/ci/batch`（+别名 `/ci/batch`）与连接池**：
  - 进程级 h2 连接池，按目标 URL 各持有一条连接，连接编号单调递增；
  - 复用前强制校验“匹配且仍有效”的 PING ACK（opaque token 匹配 + TTL），
    探活时限 `probe_timeout_seconds` 与 ACK 有效期 `ping_ack_ttl_seconds`
    逐请求可配，且支持环境变量默认值；
  - 探活失败自动换连接（最多一次新建），连不上/探活失败整批 `not_sent`；
  - 发送开始后断线：保留到手 2xx 回执，其余 `pending_verification`，本批不重发，
    故障连接摘除，下一批自动新建；
  - 响应返回所用连接编号、是否等过探活、逐项回执状态与**实际流号**（连接内
    跨批次单调递增），另有 `GET /api/v1/ci/pool` 池快照便于核对。
- h2 客户端：单连接整批多流、连接内流号分配、PING/PING ACK（token 匹配）、
  响应体收集、GOAWAY(`ConnectionTerminated`) 解析、EOF/RST/超时区分、
  DATA 帧按 16384 分片、新连接补送、连接健康标记。
- 严格按题面的分类规则与两种预算装箱策略；结构化响应含原流号、状态、
  补送字节数、待核对/待补交清单与下一步建议。
- Dockerfile ×2 + `docker-compose.yml`（健康检查、命名卷、端口映射、依赖顺序、
  探活环境变量）。
- 可运行示例（stdlib 客户端 ×2、curl 脚本 12 段、57 项 selftest）、38 项 pytest、
  本地无 Docker 运行脚本、本 README。

### 已验证（在本沙箱）

- 上述第 8 节全部自动化与手工验证；关键协议行为（GOAWAY last 边界、
  无 GOAWAY 全待核对、预算分裂与跳过、新连接补送、账本逐笔一致、
  32KiB 边界与分片、curl 互操作、**h2 PING 探活与 ACK 有效期复用、
  探活失败换连接、发送前后断连的两种语义**）均有断言或实际输出佐证。

### 未完成 / 限制（如实说明）

- **未在本沙箱实际 `docker compose up --build`**：环境无 `docker`/守护进程。
  Compose 与 Dockerfile 已按可运行标准编写并通过 YAML/编译校验，且相同入口
  （`python -m gateway_pkg.main` / `python -m relay_pkg.main`）与锁定依赖版本
  已在 Python 3.11 上以独立进程完整验证；请在有 Docker 的环境执行
  `docker compose up --build` 后运行 `python3 examples/selftest.py` 做最终确认
  （selftest 默认端口即 Compose 宿主映射端口）。
- 仅提供 **h2c 明文**联调，未实现 TLS/ALPN、鉴权、多租户与限流。
- 编排为**同步单次请求**：run/ci-batch 执行期间的状态在响应中返回，不做服务端
  任务队列；连接池为**单进程内**复用（uvicorn 单 worker）。多 worker/多副本
  部署时各进程独立持池，不跨进程共享连接；账本持久化在卷中，但进行中的批次
  不持久化（可用相同 `batch_id`/`item_id` 重新发起并对账）。
- **待核对项的自动对账/补偿闭环未自动化**：系统只保证不盲目补送并提供账本
  查询与结构化状态；CI 需结合新网关账本核对后决定是否重发 `pending_verification`
  项（`/ci/batch` 明确保证本批不自动重发，避免对可能已入账的项重复上报）。
- 预算策略默认 `greedy_skip`（对题面“能装下的继续送”的直接实现）；
  若 CI 希望“预算到哪算哪、后续一律不送”，可传 `"budget_policy":"strict_prefix"`。
