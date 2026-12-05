# 验证记录（2026-12-05 更新：新增旁路采样）

## 环境

- 主机：Linux 6.8（Ubuntu 24.04 系），Python 3.11.2，无 root / 无 sudo。
- 沙箱内**没有安装 Docker 守护进程**（`docker`/`podman`/`dockerd` 均不存在，
  无 `/run/docker.sock`），因此无法在本环境实际执行 `docker compose up --build`。
- 为完成“实测”，使用项目**同一份应用代码、同一组 uvicorn 入口与等价拓扑**，
  以四个独立进程运行（`scripts/local_stack.sh`）：
  - `app.receiver:app` 链路 A：UDP `0.0.0.0:9001` + HTTP `127.0.0.1:8081`
  - `app.receiver:app` 链路 B：UDP `0.0.0.0:9002` + HTTP `127.0.0.1:8082`
  - `app.receiver:app` **诊断端**（`RECEIVER_MODE=diag`）：UDP `9100` + HTTP `8083`
  - `app.control:app`：HTTP `127.0.0.1:8000` + UDP 入口 `0.0.0.0:5000` +
    ACK 接收 `127.0.0.1:9200`，线路指向 `127.0.0.1:9001/9002`，
    接收端查询指向 `127.0.0.1:8081/8082`，诊断端指向 `127.0.0.1:9100`，
    `IDLE_TIMEOUT=2`、`REBALANCE_INTERVAL=0.2`（与 Compose 仅超时参数不同）。
- 依赖装在临时 venv（`/tmp/gsbvenv`）：fastapi 0.115.6、uvicorn 0.34.0、
  pydantic 2.14.4、pytest 8.3.4、httpx 0.28.1、pyflakes、pyyaml。

## 1. 静态与配置核对

| 检查 | 命令 | 结果 |
| --- | --- | --- |
| Python 编译 | `python -m py_compile app/*.py scripts/*.py tests/*.py` | 通过 |
| 未用导入/明显问题 | `pyflakes app/ scripts/ tests/` | clean |
| Shell 语法 | `bash -n scripts/local_stack.sh scripts/api_examples.sh` | 通过 |
| Compose 配置 | `docker-compose -f docker-compose.yml config --quiet`（Compose v2.32.4 独立二进制，仅客户端校验） | `COMPOSE_CONFIG_VALID`，4 个服务（`forwarder`/`uplink-a`/`uplink-b`/`diag`）与全部端口映射归一化正确 |

> 说明：`docker compose config` 只做客户端解析/校验，不需要 daemon；
> 镜像构建与 `compose up` 因环境无 Docker daemon 未执行（见 README“未完成/受限项”）。

## 2. 单元 / API 测试：18 项全部通过

命令：`/tmp/gsbvenv/bin/python -m pytest tests/ -v`

```
tests/test_api.py::test_control_api_routes_and_receiver_aggregation_degrades PASSED
tests/test_api.py::test_receiver_records_real_udp_order PASSED
tests/test_api.py::test_sampling_api_against_real_diag_receiver PASSED
tests/test_forwarder.py::ForwarderCoreTests::test_all_links_down_buffers_then_drains_on_recovery_once PASSED
tests/test_forwarder.py::ForwarderCoreTests::test_new_flows_round_robin_between_available_links PASSED
tests/test_forwarder.py::ForwarderCoreTests::test_only_flows_on_failed_link_are_migrated PASSED
tests/test_forwarder.py::ForwarderCoreTests::test_pause_accumulates_and_failover_moves_queue_once_in_order PASSED
tests/test_forwarder.py::ForwarderCoreTests::test_recovery_keeps_current_link_until_drained_and_idle_timeout PASSED
tests/test_forwarder.py::ForwarderCoreTests::test_reset_runtime_clears_state PASSED
tests/test_sampler.py::SamplerTests::test_budget_shared_by_pending_and_unconfirmed PASSED
tests/test_sampler.py::SamplerTests::test_egress_reflects_actual_link_after_failover PASSED
tests/test_sampler.py::SamplerTests::test_failed_production_send_is_not_mirrored PASSED
tests/test_sampler.py::SamplerTests::test_late_ack_not_counted_in_next_session PASSED
tests/test_sampler.py::SamplerTests::test_mirror_send_failure_marks_missing_and_frees_budget PASSED
tests/test_sampler.py::SamplerTests::test_only_successful_packets_of_selected_flow_are_mirrored PASSED
tests/test_sampler.py::SamplerTests::test_single_session_enforced PASSED
tests/test_sampler.py::SamplerTests::test_stop_freezes_report_and_late_acks_are_inert PASSED
tests/test_sampler.py::SamplerTests::test_stuck_diag_does_not_block_production PASSED
======================== 18 passed in 1.51s ========================
```

新增 10 项采样测试覆盖：

| 测试 | 断言要点 |
| --- | --- |
| `only_successful_packets_of_selected_flow_are_mirrored` | 只镜像选中流且只镜像成功发送；`raw_b64` 可逐字节还原、`flow_seq`、`egress` 正确 |
| `egress_reflects_actual_link_after_failover` | 故障迁移后镜像 `egress.link` 从 A 变 B |
| `budget_shared_by_pending_and_unconfirmed` | 每包 2B、上限 10B → 0..4 占用、5..9 进 `missing.space`；ACK 后释放 |
| `stuck_diag_does_not_block_production` | 镜像 worker 停止时生产 20 包全部发出、零错误 |
| `stop_freezes_report_and_late_acks_are_inert` | 停采 `missing.unconfirmed=[0,1,2]`；迟到 ACK 后报告逐字节不变 |
| `late_ack_not_counted_in_next_session` | 旧会话 ACK 不改变新会话确认/预算 |
| `single_session_enforced` | 第二条 409；空闲 stop 报错；停止后可再开 |
| `mirror_send_failure_marks_missing_and_frees_budget` | 镜像失败记 `missing.mirror_error` 且释放预算 |
| `failed_production_send_is_not_mirrored` | 生产发送失败不产生镜像、不计候选 |
| `test_sampling_api_against_real_diag_receiver`（API） | 真实 UDP 诊断端暂停→生产照常→停采冻结→恢复迟到 ACK 无效→新会话仅确认新样本 |

## 3. 端到端实测：59 项断言全部通过

命令（四进程栈运行中）：

```
/tmp/gsbvenv/bin/python scripts/e2e_test.py
# E2E 结果: PASS=59  FAIL=0   （退出码 0）
```

去色完整输出见 [`e2e-test-output.txt`](./e2e-test-output.txt)。原 39 项行为断言
（轮选/积包切换/恢复回切/交错/双向迁移/聚合）全部保留并通过；新增 20 项采样断言：

- 诊断端卡住时生产两路仍实收 6 包（0.003s），序号 `0..5` 有序；
- 采样使用启动时给定的 `max_bytes`；第二条 start 返回 409；
- 诊断端 `paused=true` 且积压 5 条镜像；采样中 `confirmed_count=0` 且
  `used_bytes > 0`（排队+未确认占预算）；
- 停采报告 `missing.unconfirmed == [1..5]`、`frozen=true`；
- 恢复后迟到 ACK 不改变冻结报告（JSON 逐字节比对），`late_acks_ignored_total` 增长；
- 新会话 id 不同、只确认新序号 `[6]`，旧 ACK 未计入；
- 停采后 `GET /api/sampling` 返回 `frozen=true` + `last_report`。

## 4. 旁路采样演示脚本：20 项断言全部通过

命令：

```
/tmp/gsbvenv/bin/python scripts/sampling_demo.py
# 采样演示结果: PASS=20  FAIL=0   （退出码 0）
```

去色输出见 [`sampling-demo-output.txt`](./sampling-demo-output.txt)。关键实测数据：

- 新流 `SAMP`（独立源端口）建流后被 `POST /api/sampling/start` 绑定；第二条被 409 拒绝；
- `POST /diag/pause` 后诊断端 `paused=true`、`backlog=7`、`sample_count=0`、`ack_count=0`；
- 同时生产两路接收端实收 8 包（`0..7` 有序，耗时 0.004s）——**诊断端卡住不影响生产**；
- 采样中预算 `used_bytes=742/10000`（`inflight=7`，pending=0），确认数 0；
- 停采冻结：`candidates=7`、`confirmed=0`、`missing.unconfirmed=[1..7]`；
- `POST /diag/resume` 处理积压 7 条并回 ACK；冻结报告逐字节不变，迟到 ACK 计数增加；
- 第二次采样：新会话 id，仅确认新序号 `[8]`，旧会话迟到 ACK 未计入。

另手工实测**预算耗尽**场景（上限 200B，9 个约 105–114B 的报文，诊断端卡住）：
仅 1 个副本入预算（`budget.used_bytes=114`，未确认），其余进 `missing.space=[2..9]`；
停采报告 `missing={space:[2..9], unconfirmed:[1]}`；恢复回 ACK 后报告不变，迟到 ACK 计数 32。

## 5. 配套脚本实测

- `bash scripts/api_examples.sh`：对运行中的四进程栈执行全部 curl 示例（含新增采样
  章节，末段调用 `scripts/sampling_demo.py`），退出码 0；采样演示 20/20 通过。
- `scripts/local_stack.sh start/status/stop`：四进程（forwarder/diag/uplink-b/uplink-a）
  健康检查通过；status 正确报告 4 个 PID；stop 按进程组终止，端口
  8000/8081/8082/8083 与 UDP 5000/9001/9002/9100/9200 全部释放，pidfile 清理。
- `scripts/telemetry_client.py --flows 2 --per-flow 3`：发出 6 包，仍按源端口分为两流。

## 6. 未执行 / 受限项

1. **未在本沙箱运行 `docker compose up --build`**：环境无 Docker/Podman 守护进程
   且无 root 安装。Compose 文件已用 Compose v2 CLI 通过 `config` 校验（新增 `diag`
   服务与 `9200/udp` ACK 映射归一化正确）；镜像内运行的就是已实测的同一套代码与入口。
   在有 Docker 的主机上执行 `docker compose up --build` 即可按 README 复现。
2. 采样字节预算按**原始载荷字节**计，未计镜像信封 JSON 开销；诊断端长期卡住时
   预算持续占用直至停采（符合“排队+未确认共用上限”的需求语义），未实现 ACK 超时
   自动回收（以免把迟到 ACK 误当失败）。
3. 未做真实网络故障（iptables/丢包/延迟）注入；“断链”是控制面模拟。
   UDP 本身不保证可靠传输；本方案在 compose/本机网络无丢包条件下做到
   不重发、不复制、流内有序。
4. 未做高并发/长稳压测与队列满丢弃的压力测试。
5. API 未加鉴权（定位为厂区内网本地管理接口）。
