# relay — 可靠通知投递服务

> AI Coding 作业：API 通知系统设计与实现。
> **设计文档（系统边界 / 投递语义 / 失败处理 / 取舍与演进）→ [docs/design.md](docs/design.md)**
> **AI 使用说明 → [docs/ai-usage.md](docs/ai-usage.md)**

业务系统把要发给外部供应商的 HTTP 通知提交给 relay，relay 先持久化再异步投递：
自动重试（指数退避 + 抖动）、失败分类（可重试 / 永久）、死信兜底、全程留痕可查。
投递语义为**至少一次**。

```
业务系统 ──提交──▶ relay（落库 → 异步投递 → 重试 → 死信）──▶ 外部供应商 API
```

## 快速开始

要求：Go 1.22+（唯一第三方依赖是纯 Go 的 SQLite 驱动，无 cgo、无 Docker）。

```bash
# 启动（演示模式：重试间隔缩短为 2s,4s,8s 便于观察；生产间隔见下文）
go run ./cmd/server -retry-schedule 2s,4s,8s
```

提交一个通知：

```bash
curl -s -X POST localhost:8080/v1/notifications -d '{
  "url": "https://vendor.example.com/webhook",
  "method": "POST",
  "headers": {"Authorization": "Bearer vendor-token"},
  "body": {"event": "user.registered", "user_id": 42},
  "idempotency_key": "user-registered-42"
}'
# => 202 {"id":"ntf_...","status":"pending"}
```

查询投递状态与每次尝试明细：

```bash
curl -s localhost:8080/v1/notifications/ntf_xxx
```

一键复现全部核心场景（成功 / 重试后成功 / 死信 / 手动复活 / 幂等去重）：

```bash
./scripts/demo.sh
```

运行测试：

```bash
go test -race ./...
```

## API

| 端点 | 说明 |
|---|---|
| `POST /v1/notifications` | 提交通知，落库成功即返回 `202 + id`；带相同 `idempotency_key` 的重复提交返回已有任务（`200, deduplicated: true`） |
| `GET /v1/notifications/{id}` | 任务状态 + 全部投递尝试记录（状态码 / 错误 / 耗时） |
| `POST /v1/notifications/{id}/retry` | 手动复活死信任务（仅 `dead` 状态，否则 `409`） |
| `GET /healthz` | 健康检查 |

`POST /v1/notifications` 请求字段：

| 字段 | 必填 | 说明 |
|---|---|---|
| `url` | 是 | 目标地址，http(s) |
| `method` | 否 | 默认 `POST`，支持 GET/POST/PUT/PATCH/DELETE |
| `headers` | 否 | 原样附加到投递请求 |
| `body` | 否 | JSON 对象/数组原样投递；JSON 字符串则投递其内容（配合自定义 `Content-Type` 可发非 JSON 载荷） |
| `idempotency_key` | 否 | 提交去重键，同时以 `X-Idempotency-Key` 头透传给接收方 |
| `max_attempts` | 否 | 最大尝试次数，默认 10，上限 20 |

任务状态机：`pending → delivering → succeeded | dead`，死信可手动复活回 `pending`。

## 行为速览

- **重试**：默认间隔表 `10s, 30s, 2m, 10m, 30m, 1h, 2h, 4h, 8h`（±20% 抖动），约 16 小时内完成 10 次尝试，可用 `-retry-schedule` 覆盖。
- **失败分类**：5xx / 408 / 429 / 网络错误重试；其余 4xx 与 3xx 视为永久失败直接进死信（重试无意义，尽早暴露）。
- **崩溃恢复**：投递中的任务带租约，进程崩溃后租约过期自动回到待投递，不丢任务。
- **可观测**：每次尝试都写 `attempts` 表，结构化日志输出投递结果。

## 代码结构

```
cmd/server/           装配与启动参数
internal/api/         三个 HTTP 端点 + 校验
internal/store/       SQLite 持久化（任务表即队列）
internal/dispatcher/  轮询 + worker 池 + 状态机推进
internal/delivery/    单次 HTTP 投递、失败分类、退避计算
internal/e2e/         端到端测试（真实 HTTP 收发）
scripts/demo.sh       冒烟演示脚本
docs/                 设计文档与 AI 使用说明
```
