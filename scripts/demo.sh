#!/bin/bash
# 一键冒烟演示：起 relay + mock 接收端，走完 成功 / 幂等去重 / 重试 /
# 死信 / 手动复活 / 409 全部核心场景。约 15 秒。
set -u
cd "$(dirname "$0")/.."

RELAY_PORT=9098
RECV_PORT=9099
WORKDIR=$(mktemp -d)
API="http://127.0.0.1:${RELAY_PORT}"

cleanup() { kill "$RECV_PID" "$RELAY_PID" 2>/dev/null; rm -rf "$WORKDIR"; }
trap cleanup EXIT

# 先 build 再直接运行二进制：kill 干净，避免 go run 的子进程残留占用端口
go build -o "$WORKDIR/relay" ./cmd/server || exit 1

python3 scripts/receiver.py "$RECV_PORT" &
RECV_PID=$!
"$WORKDIR/relay" -addr ":${RELAY_PORT}" -db "$WORKDIR/relay.db" \
  -poll 200ms -retry-schedule 1s,1s > "$WORKDIR/relay.log" 2>&1 &
RELAY_PID=$!

up=""
for i in $(seq 1 50); do
  curl -sf "$API/healthz" > /dev/null 2>&1 && up=1 && break
  sleep 0.2
done
if [ -z "$up" ]; then
  echo "relay 启动失败（端口 ${RELAY_PORT} 被占用？），日志：" >&2
  cat "$WORKDIR/relay.log" >&2
  exit 1
fi

json_get() { python3 -c "import sys,json;print(json.load(sys.stdin)$1)"; }

PAYLOAD='{
  "url":"http://127.0.0.1:'"$RECV_PORT"'/ok",
  "headers":{"X-Vendor-Token":"abc"},
  "body":{"event":"user.registered","user_id":42},
  "idempotency_key":"reg-42"}'

echo "=== 1. 提交通知（带 header / body / 幂等键），接收端返回 200 ==="
R=$(curl -s -X POST "$API/v1/notifications" -d "$PAYLOAD")
echo "$R"
ID_OK=$(echo "$R" | json_get '["id"]')

echo "=== 2. 相同幂等键 + 相同内容重复提交 -> 去重，返回同一任务 ==="
curl -s -X POST "$API/v1/notifications" -d "$PAYLOAD"; echo

echo "=== 2b. 相同幂等键 + 不同内容 -> 409（拒绝静默吞掉新通知） ==="
curl -s -w " [%{http_code}]\n" -X POST "$API/v1/notifications" \
  -d '{"url":"http://127.0.0.1:'"$RECV_PORT"'/ok","body":"something-else","idempotency_key":"reg-42"}'

echo "=== 3. 接收端先 503 两次再 200 -> 自动重试后成功 ==="
ID_FLAKY=$(curl -s -X POST "$API/v1/notifications" \
  -d '{"url":"http://127.0.0.1:'"$RECV_PORT"'/flaky","body":"hello"}' | json_get '["id"]')

echo "=== 4. 接收端 400 -> 永久失败，直接死信 ==="
ID_BAD=$(curl -s -X POST "$API/v1/notifications" \
  -d '{"url":"http://127.0.0.1:'"$RECV_PORT"'/bad"}' | json_get '["id"]')

echo "...等待投递与重试收敛（6s）..."
sleep 6

echo "=== 重试任务详情（应为 succeeded，3 次尝试：503, 503, 200） ==="
curl -s "$API/v1/notifications/$ID_FLAKY" | python3 -m json.tool

echo "=== 死信任务详情（应为 dead，1 次尝试，outcome=permanent） ==="
curl -s "$API/v1/notifications/$ID_BAD" | python3 -m json.tool

echo "=== 5. 手动复活死信（接收端仍 400，会再次死信，但能看到第 2 次尝试） ==="
curl -s -X POST "$API/v1/notifications/$ID_BAD/retry"; echo
sleep 2
curl -s "$API/v1/notifications/$ID_BAD" | \
  python3 -c 'import sys,json;d=json.load(sys.stdin);print("status:",d["task"]["status"],"| attempts:",len(d["attempts"]))'

echo "=== 6. 对已成功的任务调用 retry -> 409 ==="
curl -s -o /dev/null -w "%{http_code}\n" -X POST "$API/v1/notifications/$ID_OK/retry"

echo "=== 完成。relay 日志见 $WORKDIR/relay.log（脚本退出后清理） ==="
