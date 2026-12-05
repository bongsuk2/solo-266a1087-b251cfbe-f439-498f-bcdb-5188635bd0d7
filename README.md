# GSB 厂区双上联 UDP 转发器（FastAPI + Docker Compose）

厂区两条上联（链路 A / 链路 B）平时分担设备遥测。本项目实现一个由 FastAPI
管理的本地 UDP 转发器：

- 设备遥测从 UDP `:5000` 进入，**按来源 IP + 源端口区分流**；
- 新流在当前可用线路间**轮选（round-robin）**，流与线路绑定；
- 控制接口可**暂停 / 放行出包**（暂停时报文在 per-flow 队列积包）；
- 可**模拟某一路断开与恢复**：断开时只把故障线路上的流迁到另一路，
  队列中积压报文随流转发，**每包只发送一次**；
- 每条流由独立 worker + FIFO 队列发送，**流内严格按入队顺序送达**，
  不同流并发、可以交错；
- 线路恢复后，已分配流**继续走当前线路**，等队列清空且空闲超时
  （`IDLE_TIMEOUT`）后才把流重新选回归属线路；
- `GET /api/received` **返回两路 UDP 接收端各自的实际实收顺序**；
- 提供 Docker Compose 一键启动、API 示例脚本与端到端实测脚本。

## 架构

```
厂区设备 (UDP 遥测, 每个源端口 = 一条流)
   │  UDP :5000
   ▼
┌──────────────────────────────────────────────────────────────┐
│ forwarder 服务 (FastAPI/uvicorn + asyncio)                    │
│                                                               │
│  IngestProtocol ──► Forwarder.ingest()                        │
│        流 key = 源IP:源端口                                    │
│        ┌─────────────── 每流: asyncio.Queue + 专属 worker ─┐  │
│        │ FlowState: home_link(建流轮选) / active_link(当前)  │  │
│        │  gate(全局暂停/放行)  backlog  idle_since            │  │
│        └─────────────────────────────────────────────────────┘  │
│  路由: 新流 RR(可用链路) │ 断链迁移 │ 恢复后空闲回切巡检         │
│  控制面: /api/gate/* /api/links/{A,B}/down|up /api/flows       │
│         /api/trace /api/received (聚合两路接收端 HTTP)          │
└───────────────┬──────────────────────────────┬────────────────┘
        UDP → uplink-a:9001            UDP → uplink-b:9002
        ┌──────────────────┐           ┌──────────────────┐
        │ uplink-a 接收端   │           │ uplink-b 接收端   │
        │ 记录实收顺序       │           │ 记录实收顺序       │
        │ HTTP :8081        │           │ HTTP :8082        │
        │  GET /received    │           │  GET /received    │
        └──────────────────┘           └──────────────────┘
                 ▲ 控制面通过 HTTP 并发聚合两路 /received
```

三个应用入口共用同一镜像：

| 服务 | 入口 | 角色 | 端口 |
| --- | --- | --- | --- |
| `forwarder` | `uvicorn app.control:app` | FastAPI 控制面 + UDP 转发器 | `8000/tcp`、`5000/udp` |
| `uplink-a` | `uvicorn app.receiver:app`（`RECEIVER_LINK=A`） | A 路 UDP 接收端 + 顺序查询 | `8081/tcp`、`9001/udp` |
| `uplink-b` | 同上（`RECEIVER_LINK=B`） | B 路 UDP 接收端 + 顺序查询 | `8082/tcp`、`9002/udp` |
| `device-sim`（可选 profile `demo`） | `scripts/telemetry_client.py` | 持续遥测发生器 | — |

## 快速开始（Docker Compose）

```bash
# 构建并启动三个服务
docker compose up --build

# 可选：额外启动持续打流的设备模拟器
docker compose --profile demo up --build
```

启动后：

- 控制面 / Swagger 文档：<http://127.0.0.1:8000/docs>
- 两路实收顺序：<http://127.0.0.1:8000/api/received>
- 接收端直查：<http://127.0.0.1:8081/received>、<http://127.0.0.1:8082/received>

另开终端发送遥测（两个源端口 = 两条流，会轮选到 A/B）：

```bash
python3 scripts/telemetry_client.py --host 127.0.0.1 --port 5000 --flows 2 --per-flow 10
```

一键 API 示例（curl 全流程）：

```bash
bash scripts/api_examples.sh
```

完整接口说明见 [`docs/API.md`](docs/API.md)。

### 关键环境变量（forwarder）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `INGEST_HOST` / `INGEST_PORT` | `0.0.0.0` / `5000` | 设备 UDP 入口 |
| `LINK_A_HOST` / `LINK_A_UDP_PORT` / `LINK_A_HTTP_URL` | `uplink-a` / `9001` / `http://uplink-a:8081` | A 路目标与接收端查询地址 |
| `LINK_B_*` | `uplink-b` / `9002` / `http://uplink-b:8082` | B 路 |
| `IDLE_TIMEOUT` | `5` | 队列清空后空闲多久才重新选路（秒） |
| `REBALANCE_INTERVAL` | `0.25` | 空闲回切巡检周期（秒） |
| `FLOW_QUEUE_MAX` | `10000` | 每流积压队列上限（报文数） |
| `GATE_INITIALLY_PAUSED` | `false` | 启动即暂停出包 |

## 无 Docker 时的本地验证（本交付已实测）

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
PYTHON=.venv/bin/python bash scripts/local_stack.sh start   # 三进程 + 健康检查
.venv/bin/python scripts/e2e_test.py                        # 39 项端到端断言
bash scripts/local_stack.sh status
bash scripts/local_stack.sh stop
```

## 核心行为与正确性设计

1. **流标识**：`Forwarder.ingest()` 以 UDP 回调的 `(源 IP, 源端口)` 为 key；
   每条流创建一个 `asyncio.Queue` 和一个常驻 worker。
2. **轮选**：新流创建时对当前 `up` 的线路列表用独立 `itertools.count` 取模轮选；
   某路断开时候选集实时收缩，因此轮选永远只在可用线路间进行。
3. **FIFO 与一次发送**：每流只有一个消费者，`Queue.get()` 一次取出一个报文、
   worker 内同步 `sendto` 完成后才处理下一个；报文无重发/复制路径。
   `flow.backlog` 在入队时 +1、发送尝试完成后 −1，且包含“已出队但被闸门
   挂起”的在制报文，保证“队列清空”判定不漏包。
4. **暂停闸门**：全局 `asyncio.Event`；暂停时 worker 在发送前等待，
   报文稳定留在流管线中；恢复后按序排空。
5. **断链迁移**：`set_link_down()` 在同一事件循环线程内同步完成
   “标记 down → 遍历流表 → 仅对 `active_link == 故障线` 的流改派”，
   目标在其余 up 线路间轮选；API 响应返回每条迁移明细。
   队列是 per-flow 的，迁移只改 `active_link` 指针，队列报文自然随流改道。
6. **恢复回切**：`set_link_up()` 不移动任何健康流；巡检任务每
   `REBALANCE_INTERVAL` 扫描，仅当 `backlog==0`、`idle_for >= IDLE_TIMEOUT`
   且 `active_link != home_link`、home 已恢复时，才把流选回 home。
   双断导致 active 线路仍 down 的卡死流在恢复时立即解卡（不属于空闲回切）。
7. **可观测/可核对**：接收端按到达索引记录每包（解析 JSON 的 flow/seq/label，
   原始载荷存 `raw`）；控制面 `/api/received` 并发聚合两路顺序；
   `/api/trace` 保留转发侧每包发送轨迹（流序号、线路、ok），
   供“每包一次/流内有序”双向对账。

## 目录结构

```
app/
  config.py        环境变量配置（Settings / LinkEndpoint）
  forwarder.py     UDP 转发核心：流表、每流 worker、轮选、闸门、迁移、回切、轨迹
  control.py       FastAPI 控制面 + 两路接收端聚合
  receiver.py      单路 UDP 接收端 + /received 实收顺序 HTTP 服务
scripts/
  telemetry_client.py  设备遥测发生器（标准库，API 示例配套）
  e2e_test.py          端到端实测脚本（39 项断言，仅标准库）
  local_stack.sh       无 Docker 的三进程栈 start/stop/status
  api_examples.sh      curl API 全流程示例
tests/
  test_forwarder.py    核心语义单元测试（6 项，FakeSender）
  test_api.py          控制面/接收端 API 测试（2 项，TestClient + 真实 UDP）
docs/
  API.md               完整 API 参考与示例
  VERIFICATION.md      实测记录与证据
  e2e-test-output.txt  E2E 实测原始输出（两次运行均 39/39）
docker-compose.yml     Compose 编排
Dockerfile             三服务共用镜像（python:3.11-slim）
requirements.txt       运行依赖锁定
requirements-dev.txt   测试依赖
```

## 交付核对：已实现 / 已验证 / 未完成

### 已实现（代码 + 编排 + 文档，全部在本仓库）

- [x] FastAPI 控制面管理本地 UDP 转发器（`app/control.py`），Swagger `/docs` 可用。
- [x] 按来源地址+端口区分流；新流在可用线路间轮选（`app/forwarder.py`）。
- [x] 暂停 / 放行出包：`POST /api/gate/pause`、`/resume`、`/api/gate`。
- [x] 模拟 A/B 任一路断开与恢复：`POST /api/links/{A,B}/down|up`。
- [x] 断链只迁故障线路上的流；积压报文随流转发；每包仅发送一次；流内 FIFO、跨流交错。
- [x] 恢复后粘性走当前线路，队列清空 + 空闲超时后才回切归属线路（参数可调）。
- [x] 两路独立 UDP 接收端记录实收顺序，`GET /api/received` 聚合返回
  （另提供接收端直查 `/received`、`/health`、`POST /reset`）。
- [x] Docker Compose 编排（forwarder + uplink-a + uplink-b，含端口/环境/依赖），
  共用 Dockerfile；可选 `demo` profile 设备模拟器。
- [x] API 示例：`docs/API.md`、`scripts/api_examples.sh`、`scripts/telemetry_client.py`。
- [x] 自动化测试与实测脚本：`tests/`（8 项）、`scripts/e2e_test.py`（39 项断言）。

### 已验证（本环境实际执行，证据见 [`docs/VERIFICATION.md`](docs/VERIFICATION.md)）

- [x] `pytest tests/`：**8 passed**（轮选、积包切换、一次发送、FIFO、
  空闲回切、只迁故障流、双断缓冲、重置、API 路由、接收端真实 UDP 收包）。
- [x] `scripts/e2e_test.py` 对真实三进程栈三次运行均为 **PASS=39 / FAIL=0**，
  覆盖积包切换 A→B、反向 B→A、恢复后空闲回切、跨流交错（切换 19 次）、
  每包恰好一次、两路实收顺序对账（45 入 = 45 发 = 19+26 实收，零错误零丢弃）；
  脚本通过流表差集发现服务端 flow key，对 Docker 发布端口 NAT 拓扑同样适用。
- [x] `telemetry_client.py` 实发验证轮选与顺序；`api_examples.sh` 全 curl 流程退出 0。
- [x] `local_stack.sh start/status/stop` 完整生命周期验证，端口与进程干净回收。
- [x] `docker-compose.yml` 经 Docker Compose v2.32.4 `config --quiet` 校验通过；
  Python 编译、pyflakes、bash 语法检查均通过。

### 未完成 / 受限项（如实说明）

- [ ] **本沙箱无 Docker 守护进程且无 root，未实际执行 `docker compose up --build`**；
  Compose 文件仅通过客户端配置校验。容器内运行的代码、依赖版本、uvicorn 入口与
  已实测的三进程方式完全一致；在具备 Docker 的环境按上文命令即可复现，
  建议首次运行后执行 `python3 scripts/e2e_test.py --api-base http://127.0.0.1:8000`
  （Compose 默认 `IDLE_TIMEOUT=5`，脚本会自动读取该值调整等待）。
- [ ] “断链”为控制面模拟（应用层标记 + 路由切换），未注入真实网络故障
  （iptables/丢包/延迟）；UDP 无重传，可靠性依赖底层网络，本环境回环/容器网络零丢包。
- [ ] 未做高并发长稳压测；队列满策略为计数丢弃并告警（默认上限 10000/流）。
- [ ] API 无鉴权/TLS，定位为厂区内网本地管理面；跨网段部署需前置认证网关。
