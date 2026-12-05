# 验证记录（2026-12-04）

## 环境

- 主机：Linux 6.8（Ubuntu 24.04 系），Python 3.11.2，无 root / 无 sudo。
- 沙箱内**没有安装 Docker 守护进程**（`docker`/`podman`/`dockerd` 均不存在，
  无 `/run/docker.sock`），因此无法在本环境实际执行 `docker compose up --build`。
- 为完成“实测”，使用项目**同一份应用代码、同一组 uvicorn 入口与等价拓扑**，
  以三个独立进程运行（`scripts/local_stack.sh`）：
  - `app.receiver:app` 链路 A：UDP `0.0.0.0:9001` + HTTP `127.0.0.1:8081`
  - `app.receiver:app` 链路 B：UDP `0.0.0.0:9002` + HTTP `127.0.0.1:8082`
  - `app.control:app`：HTTP `127.0.0.1:8000` + UDP 入口 `0.0.0.0:5000`，
    线路指向 `127.0.0.1:9001/9002`，接收端查询指向 `127.0.0.1:8081/8082`，
    `IDLE_TIMEOUT=2`、`REBALANCE_INTERVAL=0.2`（与 Compose 仅超时参数不同）。
- 依赖装在临时 venv（`/tmp/gsbvenv`）：fastapi 0.115.6、uvicorn 0.34.0、
  pydantic 2.14.4、pytest 8.3.4、httpx 0.28.1、pyflakes、pyyaml。

## 1. 静态与配置核对

| 检查 | 命令 | 结果 |
| --- | --- | --- |
| Python 编译 | `python -m py_compile app/*.py scripts/*.py tests/*.py` | 通过 |
| 未用导入/明显问题 | `pyflakes app/ scripts/ tests/` | clean（修复 1 个未用 `sys` 导入后） |
| Shell 语法 | `bash -n scripts/local_stack.sh scripts/api_examples.sh` | 通过 |
| Compose 配置 | `docker-compose -f docker-compose.yml config --quiet`（Compose v2.32.4 独立二进制，仅客户端校验） | `COMPOSE_CONFIG_VALID`，4 个服务与全部端口映射归一化正确 |

> 说明：`docker compose config` 只做客户端解析/校验，不需要 daemon；
> 镜像构建与 `compose up` 因环境无 Docker daemon 未执行（见 README“未完成/受限项”）。

## 2. 单元 / API 测试：8 项全部通过

命令：`/tmp/gsbvenv/bin/python -m pytest tests/ -v`

```
tests/test_api.py::test_control_api_routes_and_receiver_aggregation_degrades PASSED
tests/test_api.py::test_receiver_records_real_udp_order PASSED
tests/test_forwarder.py::ForwarderCoreTests::test_all_links_down_buffers_then_drains_on_recovery_once PASSED
tests/test_forwarder.py::ForwarderCoreTests::test_new_flows_round_robin_between_available_links PASSED
tests/test_forwarder.py::ForwarderCoreTests::test_only_flows_on_failed_link_are_migrated PASSED
tests/test_forwarder.py::ForwarderCoreTests::test_pause_accumulates_and_failover_moves_queue_once_in_order PASSED
tests/test_forwarder.py::ForwarderCoreTests::test_recovery_keeps_current_link_until_drained_and_idle_timeout PASSED
tests/test_forwarder.py::ForwarderCoreTests::test_reset_runtime_clears_state PASSED
======================== 8 passed in 0.91s ========================
```

覆盖：轮选、暂停积包+故障迁移+每包一次+FIFO、恢复后空闲超时回切、
只迁移故障线路流、双断缓冲与恢复后不重发、运行态重置、
控制面路由与聚合降级、接收端真实 UDP 收包顺序与重置。

## 3. 端到端实测：39 项断言三次运行均全部通过

命令（栈运行中）：

```
/tmp/gsbvenv/bin/python scripts/e2e_test.py
# E2E 结果: PASS=39  FAIL=0   （退出码 0；三次运行结果一致）
```

去色完整输出见 [`e2e-test-output.txt`](./e2e-test-output.txt)
（最后一次运行；脚本通过流表差集发现转发器侧真实 flow key，
因此在 Docker 发布端口经 NAT 时也能正确关联，回环直连时与客户端本地端口一致）。
关键实测数据（三次运行计数完全一致）：

- 共产生 7 条流、45 个报文；转发计数 `ingested=45, sent=45, send_errors=0,
  dropped_queue_full=0`。
- 两路接收端实收合计 19 + 26 = 45，与入站/发送完全对账。
- **积包切换（A 断）**：暂停后 ACC 流积 8 包且接收端零实收；`POST /links/A/down`
  后 ACC 立即从 A 迁到 B（同批 A 上的 BASE-F1 一并迁移，B 上的 BASE-F2 不动）；
  放行后 8 包在 0.004s 内全部经 B 实收，序号严格 `0..7`，A 上无 ACC 包，
  每序号在两路合计恰好 1 次；转发 trace 为 8 条 `ok=true`、全走 B。
- **恢复回切**：A 恢复后 0.6s 采样内 ACC 仍走 B；在 `IDLE_TIMEOUT=2s` 满足后
  巡检将其回切 A（轮询测得等待约 1.52s，叠加此前采样与巡检周期，与 2s 超时吻合）；
  回切后 ACC-8 经 A 实收；全轨迹为 `0..7@B, 8@A`，无重复。
- **交错**：IL1/IL2 各 10 包交替发送，两条流各自序号 `0..9` 完整有序；
  发送轨迹中两流键交替切换 19 次。
- **反向（B 断）**：BR 先在 B 收 0..3；暂停积 4..7；断 B 后 BR 与
  BASE-F2、IL1（均在 B）迁 A，而 A 上的流（BASE-F1、ACC、IL2、GF 等）
  迁移前后 active_link 完全不变；放行后 BR 4..7 在 A 有序，0..3 保留在 B；
  B 恢复并空闲后 BR 回切 B，BR-8 经 B 实收且仅一次。
- **闸门独立验证**：暂停时新流 GF 首包积压零实收，放行后 GF-0 实收一次。
- **聚合接口**：`GET /api/received` 两路节点均 `ok=true`、`count == len(order)`，
  顺序数组含 `index/ts/source/raw/flow/seq/label`。

最终两路实收分布（第二次运行快照）：

| 接收端 | 包数 | 各流序号分布 |
| --- | --- | --- |
| A | 19 | BASE-F1:0-2；ACC:8；IL2:0-9；BR:4-7；GF:0 |
| B | 26 | BASE-F2:0-2；ACC:0-7；IL1:0-9；BR:0-3,8 |

## 4. 配套脚本实测

- `scripts/telemetry_client.py --flows 2 --per-flow 3`：发出 6 包；
  两个独立源端口分别被识别为 demo-0→A（seq 0,1,2）、demo-1→B（seq 0,1,2）。
- `bash scripts/api_examples.sh`：对运行中的栈执行全部 curl 示例，退出码 0，
  各接口返回符合文档（日志 `/tmp/gsb-stack/api-examples.log`）。
- `scripts/local_stack.sh start/status/stop`：start 健康检查通过后正常退出；
  status 正确报告三个 PID；stop 按进程组终止三进程，端口 8000/8081/8082
  与 UDP 5000/9001/9002 全部释放，pidfile 清理。

## 5. 未执行 / 受限项

1. **未在本沙箱运行 `docker compose up --build`**：环境无 Docker/Podman 守护进程
   且无 root 安装。Compose 文件已用 Compose v2 CLI 通过 `config` 校验；
   镜像内运行的就是已实测的同一套代码与入口（依赖版本与本地 venv 一致）。
   在有 Docker 的主机上执行 `docker compose up --build` 即可按 README 复现。
2. 未做真实网络故障（iptables/丢包/延迟）注入；“断链”是控制面模拟
   （线路状态 + 路由迁移，不再向该线路发送），符合需求中“模拟一路断开和恢复”。
   UDP 本身不保证可靠传输；本方案在 compose/本机网络无丢包条件下做到
   不重发、不复制、流内有序，接收端实收顺序即为最终核对依据。
3. 未做高并发/长稳压测与队列满丢弃的压力测试（队列上限默认 10000，
   满时计入 `dropped_queue_full` 并记日志，不阻塞事件循环）。
4. API 未加鉴权（定位为厂区内网本地管理接口）；如需跨网段暴露应在前置网关
   加认证/TLS。
