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
- **旁路采样**：按来源地址+端口选流，同一时间只采一条；把**成功交给生产 UDP
  套接字**的报文复制到独立诊断接收端（保留原始字节、流内序号、实际出口）；
  诊断端卡住时生产转发照常；排队与未确认副本共用启动时给定的字节上限，
  空间不足可舍弃副本；采样中可查已确认样本与因空间不足缺失的序号；停采立即
  冻结报告，未确认序号列为缺失，迟到确认不得改变报告或计入下次采样；
- 提供 Docker Compose（forwarder + 两路上联 + 诊断端）一键启动、API 示例脚本、
  采样演示脚本与端到端实测脚本。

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
│  旁路采样: Forwarder._send_one() 成功分支 → Sampler.forwarded()  │
│         独立 UDP socket + 独立 worker → diag:9100 → ACK:9200    │
└───────────────┬──────────────────────────────┬────────────────┘
        UDP → uplink-a:9001            UDP → uplink-b:9002
        ┌──────────────────┐           ┌──────────────────┐
        │ uplink-a 接收端   │           │ uplink-b 接收端   │
        │ 记录实收顺序       │           │ 记录实收顺序       │
        │ HTTP :8081        │           │ HTTP :8082        │
        │  GET /received    │           │  GET /received    │
        └──────────────────┘           └──────────────────┘
                 ▲ 控制面通过 HTTP 并发聚合两路 /received

旁路采样（仅复制成功交给生产套接字的报文；诊断端卡住不阻塞生产）:
        forwarder ── UDP 镜像信封 ──► diag:9100（诊断接收端，样本 + ACK）
             ▲                              │
             └──────── ACK(会话 id+token) ──┘   （停采后到达即迟到 ACK，被忽略）
```

四个应用入口共用同一镜像：

| 服务 | 入口 | 角色 | 端口 |
| --- | --- | --- | --- |
| `forwarder` | `uvicorn app.control:app` | FastAPI 控制面 + UDP 转发器 + 旁路采样 | `8000/tcp`、`5000/udp`、`9200/udp`(ACK) |
| `uplink-a` | `uvicorn app.receiver:app`（`RECEIVER_LINK=A`） | A 路 UDP 接收端 + 顺序查询 | `8081/tcp`、`9001/udp` |
| `uplink-b` | 同上（`RECEIVER_LINK=B`） | B 路 UDP 接收端 + 顺序查询 | `8082/tcp`、`9002/udp` |
| `diag` | 同上（`RECEIVER_MODE=diag`） | **独立诊断接收端**：样本、ACK、暂停/恢复 | `8083/tcp`、`9100/udp` |
| `device-sim`（可选 profile `demo`） | `scripts/telemetry_client.py` | 持续遥测发生器 | — |

## 快速开始（Docker Compose）

```bash
# 构建并启动四个服务（forwarder + uplink-a/b + diag）
docker compose up --build

# 可选：额外启动持续打流的设备模拟器
docker compose --profile demo up --build
```

启动后：

- 控制面 / Swagger 文档：<http://127.0.0.1:8000/docs>
- 两路实收顺序：<http://127.0.0.1:8000/api/received>
- 接收端直查：<http://127.0.0.1:8081/received>、<http://127.0.0.1:8082/received>
- 诊断接收端：<http://127.0.0.1:8083/health>、`/samples`、`/diag/status`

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
| `DIAG_HOST` / `DIAG_UDP_PORT` / `DIAG_HTTP_URL` | `diag` / `9100` / `http://diag:8083` | 旁路镜像的独立诊断接收端 |
| `DIAG_ACK_BIND_HOST` / `DIAG_ACK_BIND_PORT` | `0.0.0.0` / `9200` | 接收诊断端 ACK 的本地 UDP 端口 |

### 关键环境变量（diag 诊断接收端）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `RECEIVER_MODE` | `uplink` | 设为 `diag` 即以诊断接收端角色运行 |
| `RECEIVER_UDP_PORT` | `9100` | 接收旁路镜像的 UDP 端口 |
| `RECEIVER_LINK` | `DIAG` | 服务标识 |
| `DIAG_BACKLOG_MAX` | `20000` | 卡住时允许积压的镜像条数上限（超出丢最旧） |

## 无 Docker 时的本地验证（本交付已实测）

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
PYTHON=.venv/bin/python bash scripts/local_stack.sh start   # 四进程 + 健康检查
.venv/bin/python scripts/e2e_test.py                        # 59 项端到端断言
.venv/bin/python scripts/sampling_demo.py                   # 20 项采样演示断言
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
8. **旁路采样**：`Forwarder._send_one()` 仅在 `sender.send()` 成功分支调用
   `Sampler.forwarded()`；采样器校验 flow key 后做一次同步预算检查并复制到
   采样侧 deque（O(1)、绝不抛异常、绝不等待）。镜像由独立任务 + 独立 UDP
   socket 发往诊断端，诊断端逐包回 ACK；`used_bytes = 排队 + 未确认`，
   ACK 后释放。`stop` 同步标记会话失效、取消镜像任务并冻结报告：停采瞬间
   仍排队/未确认的序号进入 `missing.unconfirmed`，迟到 ACK 只记采样器级计数
   且被会话 id 校验丢弃，不改变报告、不进入下一次会话。

## 目录结构

```
app/
  config.py        环境变量配置（Settings / LinkEndpoint）
  forwarder.py     UDP 转发核心：流表、每流 worker、轮选、闸门、迁移、回切、轨迹
  control.py       FastAPI 控制面 + 两路接收端聚合
  sampler.py       旁路采样器：选流、字节预算、镜像 worker、ACK、冻结报告
  receiver.py      单路 UDP 接收端；RECEIVER_MODE=diag 时为独立诊断接收端
scripts/
  telemetry_client.py  设备遥测发生器（标准库，API 示例配套）
  sampling_demo.py     旁路采样演示（诊断端卡住/停采冻结/迟到 ACK，20 项断言）
  e2e_test.py          端到端实测脚本（59 项断言，仅标准库）
  local_stack.sh       无 Docker 的四进程栈 start/stop/status
  api_examples.sh      curl API 全流程示例
tests/
  test_forwarder.py    核心语义单元测试（6 项，FakeSender）
  test_sampler.py      旁路采样语义单元测试（8 项，Fake 发送器/镜像器）
  test_api.py          控制面/接收端 API 测试（3 项，TestClient + 真实 UDP）
docs/
  API.md               完整 API 参考与示例
  VERIFICATION.md      实测记录与证据
  e2e-test-output.txt  E2E 实测原始输出
  sampling-demo-output.txt  旁路采样演示原始输出
docker-compose.yml     Compose 编排（forwarder + uplink-a/b + diag）
Dockerfile             四服务共用镜像（python:3.11-slim）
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
- [x] **旁路采样**（`app/sampler.py` + `app/control.py`）：
  - `POST /api/sampling/start` 按来源地址+端口选流，同一时间仅一条（重复 409）；
  - 只复制**成功交给生产 UDP 套接字**的报文；保留原始字节 `raw_b64`、流内序号
    `flow_seq`、实际出口 `egress{link,host,udp_port}`；
  - 独立诊断接收端（Compose `diag` 服务，`RECEIVER_MODE=diag`）收样本并逐包回 ACK，
    可 `POST /diag/pause` 模拟卡住；诊断端卡住时生产转发照常；
  - 启动给定 `max_bytes`，**排队 + 未确认副本共同占用**，ACK 释放，空间不足舍弃
    副本并记 `missing.space`；采样中 `GET /api/sampling[/samples]` 可查已确认样本
    与空间不足缺失序号；
  - `POST /api/sampling/stop` 立即冻结报告，未确认序号列入 `missing.unconfirmed`；
    迟到 ACK 不改变报告，新会话按 `session_id` 拒绝旧 ACK。
- [x] Docker Compose 编排（forwarder + uplink-a + uplink-b + diag，含端口/环境/依赖），
  共用 Dockerfile；可选 `demo` profile 设备模拟器。
- [x] API 示例：`docs/API.md`、`scripts/api_examples.sh`、`scripts/telemetry_client.py`、
  `scripts/sampling_demo.py`（采样演示，20 项断言）。
- [x] 自动化测试与实测脚本：`tests/`（18 项）、`scripts/e2e_test.py`（59 项断言）。

### 已验证（本环境实际执行，证据见 [`docs/VERIFICATION.md`](docs/VERIFICATION.md)）

- [x] `pytest tests/`：**18 passed**（原 8 项 + 采样 10 项：只镜像成功发送且仅选中流、
  出口随故障迁移变化、预算共享/空间不足缺失、诊断端卡住不阻塞生产、停采冻结、
  迟到 ACK 不改变报告/不计入新会话、单会话约束、镜像失败记缺失并释放预算、
  失败的生产发送不镜像、真实 UDP 端到端采样链路）。
- [x] `scripts/e2e_test.py` 对真实四进程栈为 **PASS=59 / FAIL=0**：
  原 39 项行为断言全部保留，新增 20 项采样断言（诊断端卡住时生产照常有序、
  预算占用、停采冻结、迟到 ACK 无效、新会话不计旧 ACK 等）；
  脚本通过流表差集发现服务端 flow key，对 Docker 发布端口 NAT 拓扑同样适用。
- [x] `scripts/sampling_demo.py` 对真实栈 **PASS=20 / FAIL=0**（诊断端暂停时
  生产 8 包全部有序实收、停采报告 `missing.unconfirmed=[1..7]`、恢复后迟到 ACK
  不改变报告、新会话只确认新序号）。
- [x] `telemetry_client.py` 实发验证轮选与顺序；`api_examples.sh` 全 curl 流程退出 0。
- [x] `local_stack.sh start/status/stop` 完整生命周期验证，端口与进程干净回收。
- [x] `docker-compose.yml` 经 Docker Compose v2.32.4 `config --quiet` 校验通过；
  Python 编译、pyflakes、bash 语法检查均通过。

### 未完成 / 受限项（如实说明）

- [ ] **本沙箱无 Docker 守护进程且无 root，未实际执行 `docker compose up --build`**；
  Compose 文件仅通过客户端配置校验。容器内运行的代码、依赖版本、uvicorn 入口与
  已实测的四进程方式完全一致；在具备 Docker 的环境按上文命令即可复现，
  建议首次运行后执行 `python3 scripts/e2e_test.py --api-base http://127.0.0.1:8000`
  （Compose 默认 `IDLE_TIMEOUT=5`，脚本会自动读取该值调整等待）。
- [ ] “断链”为控制面模拟（应用层标记 + 路由切换），未注入真实网络故障
  （iptables/丢包/延迟）；UDP 无重传，可靠性依赖底层网络，本环境回环/容器网络零丢包。
- [ ] 未做高并发长稳压测；队列满策略为计数丢弃并告警（默认上限 10000/流）。
- [ ] 采样字节预算按原始载荷计，未按镜像信封实际网络字节；诊断端卡住且 ACK 长期不来时
  预算会持续占用直至停采（这是需求要求的“排队+未确认共用上限”语义），未实现 ACK 超时
  自动回收（避免把迟到 ACK 误当失败）。
- [ ] API 无鉴权/TLS，定位为厂区内网本地管理面；跨网段部署需前置认证网关。
