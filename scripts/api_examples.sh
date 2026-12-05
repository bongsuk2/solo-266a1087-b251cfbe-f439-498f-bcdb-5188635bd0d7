#!/usr/bin/env bash
# GSB 控制面 API 示例（curl 版）。先启动栈：
#   docker compose up --build            # 或 scripts/local_stack.sh start
# 然后：
#   bash scripts/api_examples.sh
# 也可以逐段复制到终端；API 交互文档见 http://127.0.0.1:8000/docs
set -euo pipefail

API="${API_BASE:-http://127.0.0.1:8000}"
CURL="curl -fsS --max-time 5"

j() { python3 -m json.tool 2>/dev/null || cat; }

echo "### 1) 健康检查 / 服务清单"
$CURL "$API/health" | j
$CURL "$API/" | j

echo; echo "### 2) 转发器总状态（线路 up/down、闸门、计数）"
$CURL "$API/api/status" | j

echo; echo "### 3) 流表（按来源 IP:端口 区分的流及其当前/归属线路）"
$CURL "$API/api/flows" | j

echo; echo "### 4) 暂停出包（此后设备报文在 per-flow 队列积包）"
$CURL -X POST "$API/api/gate/pause" | j
# 此时可用另一个终端打流：
#   python3 scripts/telemetry_client.py --flows 2 --per-flow 10
echo "（提示：另开终端运行 python3 scripts/telemetry_client.py --flows 2 --per-flow 10）"

echo; echo "### 5) 模拟 A 路断开：只迁移 A 上的流，积包随流改道 B"
$CURL -X POST "$API/api/links/A/down" | j

echo; echo "### 6) 放行出包：队列按流 FIFO 排空"
$CURL -X POST "$API/api/gate/resume" | j

echo; echo "### 7) 查询两路 UDP 接收端的实收顺序（核心核对接口）"
$CURL "$API/api/received" | j

echo; echo "### 8) 模拟 A 路恢复（流不会立刻回迁；队列清空且空闲超时后自动重新选路）"
$CURL -X POST "$API/api/links/A/up" | j
sleep 6   # 大于 compose 默认 IDLE_TIMEOUT=5s
$CURL "$API/api/flows" | j

echo; echo "### 9) 清空两路接收端记录与转发运行态（便于重复演示）"
$CURL -X POST "$API/api/receivers/reset" | j
$CURL -X POST "$API/api/forward/reset" | j

echo; echo "### 10) 单独切换闸门的另一种写法"
$CURL -X POST "$API/api/gate" -H 'Content-Type: application/json' -d '{"paused": true}' | j
$CURL -X POST "$API/api/gate" -H 'Content-Type: application/json' -d '{"paused": false}' | j

echo; echo "### 11) 旁路采样：诊断端卡住时转发照常、停采冻结"
DIAG="${DIAG_BASE:-http://127.0.0.1:8083}"
echo "采样端点："
echo "  POST /api/sampling/start   {source_ip, source_port, max_bytes}   （同一时间仅一条）"
echo "  GET  /api/sampling         采样中预算/确认/缺失；停采后返回冻结报告"
echo "  POST /api/sampling/stop    立即冻结报告，未确认序号列入 missing.unconfirmed"
echo "  GET  /api/sampling/samples 已确认样本（原始字节 raw_b64 / 流内序号 / 实际出口）"
echo "  GET  /api/sampling/report  最近一次冻结报告"
echo "诊断端（独立接收端）：GET $DIAG/health | /samples | /diag/status"
echo "                      POST /diag/pause 模拟卡住 | POST /diag/resume 恢复并回迟到 ACK"

echo; echo "完整可复现的演示（真实设备流 + 诊断端卡住 + 停采冻结 + 迟到 ACK 无效）："
"${PYTHON:-python3}" scripts/sampling_demo.py \
  --api-base "$API" --diag-base "$DIAG" \
  ${INGEST_HOST:+--ingest-host "$INGEST_HOST"} ${INGEST_PORT:+--ingest-port "$INGEST_PORT"}

echo; echo "示例完成。"
