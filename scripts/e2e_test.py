#!/usr/bin/env python3
"""GSB 双上联 UDP 转发器 —— 端到端实测脚本（仅标准库）。

覆盖需求中的关键行为：
  1. 新流按来源 IP:端口 区分，在可用线路间轮选；
  2. 暂停出包 → 报文在 per-flow 队列积包；
  3. 模拟一路断开 → 仅故障线路上的流迁走，积包随流改道，每包恰好一次、流内 FIFO；
  4. 恢复后流仍走当前线路，队列清空且空闲超时后才回切归属线路；
  5. 不同流并发、各自保序、可以交错；
  6. ``GET /api/received`` 返回两路 UDP 接收端的真实实收顺序。

用法（先启动 scripts/local_stack.sh 或 docker compose up）：

    python scripts/e2e_test.py --api-base http://127.0.0.1:8000 \\
        --ingest-host 127.0.0.1 --ingest-port 5000

退出码 0 表示全部断言通过。
"""

from __future__ import annotations

import argparse
import json
import socket
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from typing import Any


# --------------------------------------------------------------------------- #
# 轻量测试框架
# --------------------------------------------------------------------------- #

class Checker:
    def __init__(self) -> None:
        self.passed = 0
        self.failed = 0
        self.failures: list[tuple[str, str]] = []

    def check(self, name: str, cond: bool, detail: str = "") -> bool:
        if cond:
            self.passed += 1
            print(f"  \033[32m[PASS]\033[0m {name}")
        else:
            self.failed += 1
            self.failures.append((name, detail))
            print(f"  \033[31m[FAIL]\033[0m {name} | {detail}")
        return bool(cond)

    def info(self, msg: str) -> None:
        print(f"  \033[36m[INFO]\033[0m {msg}")

    def section(self, title: str) -> None:
        print(f"\n=== {title} ===")


# --------------------------------------------------------------------------- #
# HTTP / UDP 辅助
# --------------------------------------------------------------------------- #

def http_request(method: str, url: str, body: dict[str, Any] | None = None,
                 timeout: float = 10.0, raw: bool = False) -> Any:
    data = None
    headers = {}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
        payload = resp.read()
        if raw:
            return resp.status, payload
        return json.loads(payload.decode("utf-8"))


def wait_for(description: str, predicate, timeout: float = 20.0, interval: float = 0.15):
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            result = predicate()
            if result:
                return result
        except Exception as exc:  # noqa: BLE001
            last_error = exc
        time.sleep(interval)
    raise AssertionError(f"等待超时: {description} (timeout={timeout}s, last_error={last_error!r})")


class FlowSource:
    """一个设备流：独立源端口的 UDP socket，发送带 flow/seq/label 的 JSON。"""

    def __init__(self, name: str, ingest_host: str, ingest_port: int, bind_host: str = "127.0.0.1"):
        self.name = name
        self.ingest = (ingest_host, ingest_port)
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind((bind_host, 0))
        ip, port = self.sock.getsockname()
        self.key = f"{ip}:{port}"

    def send(self, seq: int) -> None:
        payload = json.dumps({
            "flow": self.name,
            "seq": seq,
            "label": f"{self.name}-{seq}",
            "ts": time.time(),
        }).encode("utf-8")
        self.sock.sendto(payload, self.ingest)

    def close(self) -> None:
        self.sock.close()


def received_snapshot(api: str) -> dict[str, Any]:
    return http_request("GET", f"{api}/api/received", timeout=5)


def link_records(snap: dict[str, Any], link_id: str) -> list[dict[str, Any]]:
    node = snap["links"][link_id]
    if not node.get("ok"):
        raise RuntimeError(f"receiver {link_id} unavailable: {node.get('error')}")
    return node["order"]


def flow_records(snap: dict[str, Any], flow_name: str) -> list[tuple[str, dict[str, Any]]]:
    out: list[tuple[str, dict[str, Any]]] = []
    for lid in ("A", "B"):
        for rec in link_records(snap, lid):
            if rec.get("flow") == flow_name:
                out.append((lid, rec))
    return out


def wait_flow_received(api: str, flow_name: str, count: int, timeout: float = 20.0):
    def _pred() -> list[tuple[str, dict[str, Any]]]:
        recs = flow_records(received_snapshot(api), flow_name)
        return recs if len(recs) >= count else []
    return wait_for(f"{flow_name} 实收 {count} 包", _pred, timeout=timeout)


def get_flow(api: str, key: str) -> dict[str, Any]:
    return http_request("GET", f"{api}/api/flows/{urllib.parse.quote(key, safe='')}", timeout=5)


def wait_flow_state(api: str, key: str, field: str, expected: Any, timeout: float = 15.0):
    def _pred() -> dict[str, Any] | None:
        flow = get_flow(api, key)
        return flow if flow.get(field) == expected else None
    return wait_for(f"flow {key} {field}=={expected}", _pred, timeout=timeout)


def wait_backlog(api: str, key: str, expected: int, timeout: float = 10.0) -> dict[str, Any]:
    def _pred() -> dict[str, Any] | None:
        flow = get_flow(api, key)
        return flow if flow.get("backlog") == expected else None
    return wait_for(f"flow {key} backlog=={expected}", _pred, timeout=timeout)


def flow_key_set(api: str) -> set[str]:
    return {f["key"] for f in http_request("GET", f"{api}/api/flows", timeout=5)["flows"]}


def discover_new_key(api: str, before: set[str], timeout: float = 10.0) -> str:
    """通过流表差集发现新流在转发器侧的真实 key。

    直连回环时等于客户端 ``ip:port``；经 Docker 发布端口/NAT 时服务端看到的
    是转换后的源地址，用差集发现可同时兼容两种拓扑。
    """
    def _pred() -> str | None:
        new_keys = flow_key_set(api) - before
        return next(iter(new_keys)) if len(new_keys) == 1 else None
    return wait_for("发现新流的服务端 flow key", _pred, timeout=timeout)


# --------------------------------------------------------------------------- #
# 旁路采样场景
# --------------------------------------------------------------------------- #

# 采样场景创建的客户端源，由 main 的 finally 统一关闭
_E2E_SOURCES: list["FlowSource"] = []


def count_flow_packets(api: str, flow_name: str) -> int:
    snap = received_snapshot(api)
    return len(flow_records(snap, flow_name))


def _sampling_section(chk: Checker, api: str, diag: str, args) -> None:
    """诊断端卡住 → 生产照常 → 停采冻结 → 迟到 ACK 无效 → 新采样不计旧 ACK。"""
    chk.section("6b. 旁路采样：诊断端卡住时生产照常，停采冻结报告，迟到 ACK 无效")
    try:
        health = http_request("GET", f"{diag}/health", timeout=3)
        diag_ok = health.get("mode") == "diag"
    except Exception as exc:  # noqa: BLE001
        chk.info(f"诊断端不可达（{exc}）；跳过采样场景")
        return
    if not diag_ok:
        chk.check("诊断端以 diag 模式运行", False, str(health))
        return
    chk.check("独立诊断接收端以 diag 模式运行", True)

    # 只清空诊断端样本/计数；生产接收端保留此前各阶段的实收记录
    http_request("POST", f"{diag}/reset")

    samp = FlowSource("SAMP", args.ingest_host, args.ingest_port, args.bind_host)
    _E2E_SOURCES.append(samp)  # 由 main 的 finally 统一关闭
    keys_before = flow_key_set(api)
    samp.send(0)
    samp_key = discover_new_key(api, keys_before)
    chk.info(f"SAMP 服务端 key={samp_key}（客户端本地 {samp.key}）")

    count = 6
    max_bytes = 50_000
    started = http_request("POST", f"{api}/api/sampling/start",
                           {"source_ip": samp.sock.getsockname()[0],
                            "source_port": samp.sock.getsockname()[1],
                            "max_bytes": max_bytes})
    s0 = started["sampling"]
    chk.check("采样启动并绑定到来源 IP:端口", s0["flow_key"] == samp_key and s0["active"] is True,
              str(s0))
    chk.check("采样使用启动时给定的字节上限", s0["budget"]["max_bytes"] == max_bytes, str(s0["budget"]))
    session1 = s0["session_id"]

    try:
        http_request("POST", f"{api}/api/sampling/start",
                     {"source_ip": samp.sock.getsockname()[0],
                      "source_port": samp.sock.getsockname()[1] + 1, "max_bytes": 100})
        chk.check("同一时间只允许一条采样（第二条被 409 拒绝）", False, "second start accepted")
    except urllib.error.HTTPError as exc:
        chk.check("同一时间只允许一条采样（第二条被 409 拒绝）", exc.code == 409,
                  f"status={exc.code}")

    # 诊断端卡住
    http_request("POST", f"{diag}/diag/pause")
    for i in range(1, count):
        samp.send(i)
    t0 = time.monotonic()

    def _prod_ready() -> bool:
        return count_flow_packets(api, "SAMP") >= count

    wait_for("诊断端卡住时生产仍收到全部报文", _prod_ready, timeout=args.wait_timeout)
    elapsed = time.monotonic() - t0
    recs = flow_records(received_snapshot(api), "SAMP")
    chk.check(f"诊断端卡住时生产两路仍实收 {count} 包（{elapsed:.3f}s）", len(recs) == count,
              str([(l, r.get("seq")) for l, r in recs]))
    chk.check("生产侧序号 0..N-1 有序",
              [r["seq"] for _, r in recs] == list(range(count)),
              str([r.get("seq") for _, r in recs]))

    st = http_request("GET", f"{api}/api/sampling")
    chk.check("采样中状态为同一活动会话", st["active"] is True and st["session_id"] == session1,
              str(st.get("session_id")))
    chk.check("诊断端卡住时确认样本数为 0", st["confirmed_count"] == 0, str(st["confirmed_count"]))
    chk.check("排队/未确认副本占用字节上限",
              st["budget"]["used_bytes"] > 0 or len(st["missing"]["space"]) > 0,
              str(st["budget"]))
    diag_st = http_request("GET", f"{diag}/diag/status")
    chk.check("诊断端卡住且确实积压了镜像",
              diag_st["paused"] is True and diag_st["backlog"] > 0, str(diag_st))
    chk.info(f"采样预算 {st['budget']}；诊断端 backlog={diag_st['backlog']} pending_ack=0")

    # 停采冻结
    report = http_request("POST", f"{api}/api/sampling/stop")["report"]
    frozen_blob = json.dumps(report, sort_keys=True)
    chk.check("停采立即返回冻结报告", report["frozen"] is True and report["active"] is False)
    chk.check("停采时无已确认样本", report["confirmed_count"] == 0, str(report["confirmed_count"]))
    chk.check("尚未确认的序号完整列为 missing.unconfirmed",
              report["missing"]["unconfirmed"] == list(range(1, count)),
              f"missing={report['missing']}")

    # 诊断端恢复：迟到 ACK
    resumed = http_request("POST", f"{diag}/diag/resume")
    chk.check("诊断端恢复并处理积压镜像", resumed["drained"] > 0, str(resumed["drained"]))
    time.sleep(0.4)
    rep_now = http_request("GET", f"{api}/api/sampling/report")["report"]
    chk.check("迟到 ACK 后冻结报告逐字节不变",
              json.dumps(rep_now, sort_keys=True) == frozen_blob)
    late = http_request("GET", f"{api}/api/sampling")["late_acks_ignored_total"]
    chk.check("迟到 ACK 被计数并忽略", late >= resumed["drained"], f"late_ignored={late}")

    # 新采样不计旧 ACK
    started2 = http_request("POST", f"{api}/api/sampling/start",
                            {"source_ip": samp.sock.getsockname()[0],
                             "source_port": samp.sock.getsockname()[1],
                             "max_bytes": 2000})
    session2 = started2["sampling"]["session_id"]
    chk.check("第二次采样使用新会话 id", session2 != session1)
    samp.send(count)
    wait_for("新会话确认 1 个样本",
             lambda: http_request("GET", f"{api}/api/sampling")["confirmed_count"] >= 1,
             timeout=args.wait_timeout)
    live = http_request("GET", f"{api}/api/sampling")
    raw_ok = all(len(c.get("raw_b64", "")) > 0 for c in live["confirmed"])
    chk.check("新会话样本保留原始字节、序号、实际出口",
              live["confirmed_count"] == 1 and raw_ok
              and live["confirmed"][0]["egress"]["link"] in ("A", "B")
              and live["confirmed"][0]["flow_seq"] == count,
              str(live["confirmed"][:1]))
    rep2 = http_request("POST", f"{api}/api/sampling/stop")["report"]
    chk.check("新采样只确认新序号，旧会话迟到 ACK 未被计入",
              rep2["confirmed_seqs"] == [count], str(rep2["confirmed_seqs"]))

    # 采样结束后状态回到冻结报告
    after = http_request("GET", f"{api}/api/sampling")
    chk.check("停采后 /api/sampling 返回冻结报告",
              after["active"] is False and after["frozen"] is True and after["last_report"])


# --------------------------------------------------------------------------- #
# 主场景
# --------------------------------------------------------------------------- #

def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--api-base", default="http://127.0.0.1:8000")
    parser.add_argument("--ingest-host", default="127.0.0.1")
    parser.add_argument("--ingest-port", type=int, default=5000)
    parser.add_argument("--bind-host", default="127.0.0.1")
    parser.add_argument("--diag-base", default="http://127.0.0.1:8083",
                        help="独立诊断接收端 HTTP（旁路采样用；不存在则跳过该节）")
    parser.add_argument("--wait-timeout", type=float, default=25.0)
    args = parser.parse_args()

    api = args.api_base.rstrip("/")
    diag = args.diag_base.rstrip("/")
    chk = Checker()
    sources: list[FlowSource] = []
    _E2E_SOURCES.clear()

    try:
        # ---- 0. 等待服务就绪 -------------------------------------------------
        chk.section("0. 服务就绪与 API 可达性")
        wait_for("控制面 /health", lambda: http_request("GET", f"{api}/health", timeout=3).get("ok") is True,
                 timeout=30)
        status0 = http_request("GET", f"{api}/api/status")
        chk.info(f"forwarder status: gate={status0['gate']}, idle_timeout={status0['idle_timeout']}s, "
                 f"links={[(l['id'], l['up']) for l in status0['links']]}")
        idle_timeout = float(status0["idle_timeout"])

        def _receivers_ok() -> bool:
            snap = received_snapshot(api)
            return all(snap["links"][lid].get("ok") for lid in ("A", "B"))
        wait_for("两路接收端聚合可达", _receivers_ok, timeout=20)

        try:
            docs_status, _ = http_request("GET", f"{api}/docs", timeout=5, raw=True)
            chk.check("FastAPI /docs 可访问", docs_status == 200, f"status={docs_status}")
        except Exception as exc:  # noqa: BLE001
            chk.check("FastAPI /docs 可访问", False, repr(exc))

        # 分阶段实测前重置所有运行态与接收记录
        http_request("POST", f"{api}/api/forward/reset")
        http_request("POST", f"{api}/api/receivers/reset")
        http_request("POST", f"{api}/api/gate/resume")
        http_request("POST", f"{api}/api/links/A/up")
        http_request("POST", f"{api}/api/links/B/up")
        time.sleep(0.3)

        # ---- 1. 新流轮选 + 基础 FIFO ---------------------------------------
        chk.section("1. 新流按来源地址:端口区分并在 A/B 间轮选，流内有序")
        keys_seen = flow_key_set(api)
        f1 = FlowSource("BASE-F1", args.ingest_host, args.ingest_port, args.bind_host)
        sources.append(f1)
        f1.send(0)  # 首包用于在转发器建流
        k1 = discover_new_key(api, keys_seen)
        for seq in range(1, 3):
            f1.send(seq)
        chk.info(f"BASE-F1 服务端 key={k1}（客户端本地 {f1.key}）")

        keys_seen = flow_key_set(api)
        f2 = FlowSource("BASE-F2", args.ingest_host, args.ingest_port, args.bind_host)
        sources.append(f2)
        f2.send(0)
        k2 = discover_new_key(api, keys_seen)
        for seq in range(1, 3):
            f2.send(seq)
        chk.info(f"BASE-F2 服务端 key={k2}（客户端本地 {f2.key}）")

        wait_flow_received(api, "BASE-F1", 3, timeout=args.wait_timeout)
        wait_flow_received(api, "BASE-F2", 3, timeout=args.wait_timeout)
        time.sleep(0.2)
        flows = {f["key"]: f for f in http_request("GET", f"{api}/api/flows")["flows"]}
        chk.check("两条流被识别为不同 flow key", k1 in flows and k2 in flows and k1 != k2,
                  f"keys={list(flows)}")
        chk.check("第 1 条新流轮选到 A", flows[k1]["home_link"] == "A" and flows[k1]["active_link"] == "A",
                  str(flows.get(k1)))
        chk.check("第 2 条新流轮选到 B", flows[k2]["home_link"] == "B" and flows[k2]["active_link"] == "B",
                  str(flows.get(k2)))

        snap = received_snapshot(api)
        r1 = flow_records(snap, "BASE-F1")
        r2 = flow_records(snap, "BASE-F2")
        chk.check("BASE-F1 三包全部实收于 A 且序号 0,1,2",
                  [lid for lid, _ in r1] == ["A"] * 3 and [r["seq"] for _, r in r1] == [0, 1, 2],
                  str([(l, r.get("seq")) for l, r in r1]))
        chk.check("BASE-F2 三包全部实收于 B 且序号 0,1,2",
                  [lid for lid, _ in r2] == ["B"] * 3 and [r["seq"] for _, r in r2] == [0, 1, 2],
                  str([(l, r.get("seq")) for l, r in r2]))

        # ---- 2. 积包 + 故障切换（核心） -------------------------------------
        chk.section("2. 暂停积包 → 模拟线路断开 → 只迁故障流 → 放行后积包随流切换")
        http_request("POST", f"{api}/api/gate/pause")
        st = http_request("GET", f"{api}/api/status")
        chk.check("暂停接口生效 status.paused=true", st["paused"] is True and st["gate"] == "paused")

        keys_before_acc = flow_key_set(api)
        acc = FlowSource("ACC", args.ingest_host, args.ingest_port, args.bind_host)
        sources.append(acc)
        for seq in range(8):
            acc.send(seq)
        acc_key = discover_new_key(api, keys_before_acc)
        chk.info(f"ACC 服务端 key={acc_key}（重置后第 3 条流，轮选应到 A）")
        acc_flow = wait_backlog(api, acc_key, 8, timeout=args.wait_timeout)
        failed_link = acc_flow["active_link"]
        target_link = "B" if failed_link == "A" else "A"
        chk.check("ACC 建流轮选到预期线路", acc_flow["home_link"] == failed_link and failed_link in ("A", "B"),
                  str(acc_flow))
        chk.info(f"ACC 积包 8 个，当前线路={failed_link}，故障目标将切换到 {target_link}")

        time.sleep(0.4)
        snap = received_snapshot(api)
        before = flow_records(snap, "ACC")
        chk.check("暂停期间 ACC 无任何报文到达接收端（积包中）", len(before) == 0,
                  f"already received={len(before)}")

        down_resp = http_request("POST", f"{api}/api/links/{failed_link}/down")
        migrated_keys = {m["flow"]: m for m in down_resp["migrated"]}
        chk.check("断开响应包含 ACC 流的迁移记录", acc_key in migrated_keys,
                  str(down_resp["migrated"]))
        chk.check("ACC 只迁到另一条可用线路",
                  migrated_keys[acc_key]["to"] == target_link and migrated_keys[acc_key]["action"] == "migrated",
                  str(migrated_keys.get(acc_key)))
        acc_after_down = get_flow(api, acc_key)
        chk.check("断开后 ACC active_link 立即变为备用线路",
                  acc_after_down["active_link"] == target_link, str(acc_after_down))

        # 故障线路上的其他流也应被迁走；健康线路上的流不动
        flows_after_down = {f["key"]: f for f in http_request("GET", f"{api}/api/flows")["flows"]}
        untouched = [k for k, f in flows_after_down.items() if f["active_link"] != failed_link]
        chk.check("不存在仍挂在故障线路上的流", all(f["active_link"] != failed_link
                  for f in flows_after_down.values()),
                  str({k: f["active_link"] for k, f in flows_after_down.items()}))
        chk.info(f"断开 {failed_link} 共迁移 {down_resp['migrated_count']} 条流；"
                 f"留在健康线路的流: {untouched}")

        time.sleep(0.4)
        snap = received_snapshot(api)
        chk.check("仍处暂停时 ACC 依旧零实收（报文在队列/worker 中随流等待）",
                  len(flow_records(snap, "ACC")) == 0)

        t_resume = time.monotonic()
        http_request("POST", f"{api}/api/gate/resume")
        acc_recs = wait_flow_received(api, "ACC", 8, timeout=args.wait_timeout)
        drain_elapsed = time.monotonic() - t_resume
        chk.info(f"放行后 8 个积包全部实收，耗时 {drain_elapsed:.3f}s")

        snap = received_snapshot(api)
        acc_recs = flow_records(snap, "ACC")
        acc_on_target = [(l, r) for l, r in acc_recs if l == target_link]
        acc_on_failed = [(l, r) for l, r in acc_recs if l == failed_link]
        chk.check("8 个积包全部经切换后的新线路实收", len(acc_on_target) == 8,
                  f"on {target_link}={len(acc_on_target)}, on {failed_link}={len(acc_on_failed)}")
        chk.check("故障线路上没有收到任何 ACC 积包（切换干净）", len(acc_on_failed) == 0,
                  str([(l, r.get("seq")) for l, r in acc_on_failed]))
        chk.check("新线路上 ACC 严格按入队顺序 0..7 送达",
                  [r["seq"] for _, r in acc_on_target] == list(range(8))
                  and [r["label"] for _, r in acc_on_target] == [f"ACC-{i}" for i in range(8)],
                  str([r.get("seq") for _, r in acc_on_target]))
        seq_counter = Counter(r["seq"] for _, r in acc_recs)
        chk.check("每个报文在两路接收端合计恰好出现一次（不重发/不复制）",
                  len(acc_recs) == 8 and all(seq_counter[i] == 1 for i in range(8)),
                  str(dict(seq_counter)))

        # 发送侧轨迹交叉核对：每包一次、流内序号单调、线路正确
        trace = http_request("GET", f"{api}/api/trace?flow={urllib.parse.quote(acc_key, safe='')}&limit=100")["events"]
        chk.check("转发侧 trace 记录 ACC 8 次成功发送且全部走新线路",
                  len(trace) == 8 and all(e["ok"] and e["link"] == target_link
                                          and e["flow_seq"] == i for i, e in enumerate(trace)),
                  str([(e["flow_seq"], e["link"], e["ok"]) for e in trace]))

        # ---- 3. 恢复 + 空闲超时回切 -----------------------------------------
        chk.section("3. 线路恢复后已分配流继续走当前线路，队列清空+空闲超时才重新选路")
        up_resp = http_request("POST", f"{api}/api/links/{failed_link}/up")
        chk.check("恢复接口返回 up=true", up_resp["up"] is True)

        # 恢复后短时间内（远小于 idle_timeout）不得回迁
        stayed = True
        for _ in range(4):
            time.sleep(0.15)
            f_now = get_flow(api, acc_key)
            if f_now["active_link"] != target_link:
                stayed = False
                break
        chk.check(f"恢复后 {0.6:.1f}s 内 ACC 仍走当前线路 {target_link}（不立即回切）", stayed,
                 str(get_flow(api, acc_key)))

        reroute_deadline = idle_timeout + 10.0
        t0 = time.monotonic()
        acc_rerouted = wait_flow_state(api, acc_key, "active_link", failed_link, timeout=reroute_deadline)
        reroute_elapsed = time.monotonic() - t0
        chk.check(f"空闲达到 idle_timeout={idle_timeout}s 后 ACC 回切归属线路 {failed_link}",
                  acc_rerouted["home_link"] == failed_link and acc_rerouted["active_link"] == failed_link,
                  f"elapsed={reroute_elapsed:.2f}s, flow={acc_rerouted}")
        chk.info(f"回切发生在巡检等待约 {reroute_elapsed:.2f}s 后（含空闲超时与巡检周期）")

        # 回切后新报文应走回的归属线路
        acc.send(8)
        wait_flow_received(api, "ACC", 9, timeout=args.wait_timeout)
        time.sleep(0.2)
        snap = received_snapshot(api)
        acc_after = flow_records(snap, "ACC")
        last_on_home = [r for l, r in acc_after if l == failed_link and r.get("seq") == 8]
        last_on_target = [r for l, r in acc_after if l == target_link and r.get("seq") == 8]
        chk.check("回切后 ACC-8 经恢复的归属线路实收", len(last_on_home) == 1 and len(last_on_target) == 0,
                  f"home={len(last_on_home)} target={len(last_on_target)}")
        trace = http_request("GET", f"{api}/api/trace?flow={urllib.parse.quote(acc_key, safe='')}&limit=100")["events"]
        link_seq = [(e["flow_seq"], e["link"]) for e in trace]
        chk.check("ACC 全生命周期发送轨迹：0..7 走备用线、8 走回切线，每序号一次",
                  link_seq == [(i, target_link) for i in range(8)] + [(8, failed_link)],
                  str(link_seq))

        # ---- 4. 多流交错、各自保序 ------------------------------------------
        chk.section("4. 不同流并发交错，各流仍按入队顺序送达")
        keys_before_il1 = flow_key_set(api)
        il1 = FlowSource("IL1", args.ingest_host, args.ingest_port, args.bind_host)
        sources.append(il1)
        il1.send(0)
        k_il1 = discover_new_key(api, keys_before_il1)

        keys_before_il2 = flow_key_set(api)
        il2 = FlowSource("IL2", args.ingest_host, args.ingest_port, args.bind_host)
        sources.append(il2)
        il2.send(0)
        k_il2 = discover_new_key(api, keys_before_il2)

        for i in range(1, 10):
            il1.send(i)
            il2.send(i)
            time.sleep(0.002)
        wait_flow_received(api, "IL1", 10, timeout=args.wait_timeout)
        wait_flow_received(api, "IL2", 10, timeout=args.wait_timeout)
        time.sleep(0.3)

        snap = received_snapshot(api)
        il1_recs = flow_records(snap, "IL1")
        il2_recs = flow_records(snap, "IL2")
        # 流与线路粘性：每条流的全部记录必在同一接收端，直接从实收记录取线路
        l1_link = il1_recs[0][0]
        l2_link = il2_recs[0][0]
        chk.check("IL1 流内 0..9 有序且全部到达其当前线路",
                  [r["seq"] for _, r in il1_recs] == list(range(10))
                  and all(l == l1_link for l, _ in il1_recs),
                  str([(l, r.get("seq")) for l, r in il1_recs]))
        chk.check("IL2 流内 0..9 有序且全部到达其当前线路",
                  [r["seq"] for _, r in il2_recs] == list(range(10))
                  and all(l == l2_link for l, _ in il2_recs),
                  str([(l, r.get("seq")) for l, r in il2_recs]))

        trace_all = http_request("GET", f"{api}/api/trace?limit=2000")["events"]
        timeline = [e["flow_key"] for e in trace_all if e["flow_key"] in (k_il1, k_il2)]
        switches = sum(1 for a, b in zip(timeline, timeline[1:]) if a != b)
        chk.info(f"IL1/IL2 发送轨迹交错切换次数={switches}（时间线端口序列前 20: "
                 f"{[k.split(':')[-1] for k in timeline[:20]]}）")
        chk.check("两条流的发送在时间上交错（非整条流串行）", switches >= 4, f"switches={switches}")

        # ---- 5. 另一方向（B 断 → 迁 A → B 恢复回切）+ 只迁故障流 -------------
        chk.section("5. 反向验证：模拟 B 路断开/恢复，并核对只迁移故障线路上的流")
        keys_before_br = flow_key_set(api)
        br = FlowSource("BR", args.ingest_host, args.ingest_port, args.bind_host)
        sources.append(br)
        for seq in range(4):
            br.send(seq)
        br_key = discover_new_key(api, keys_before_br)
        wait_flow_received(api, "BR", 4, timeout=args.wait_timeout)
        time.sleep(0.2)
        br_flow = get_flow(api, br_key)
        br_failed = br_flow["active_link"]
        br_target = "A" if br_failed == "B" else "B"
        chk.info(f"BR 服务端 key={br_key} 初始线路={br_failed}（按轮选预期为 B）")

        fmap_before = {f["key"]: f for f in http_request("GET", f"{api}/api/flows")["flows"]}
        healthy_keys = [k for k, f in fmap_before.items() if f["active_link"] != br_failed]

        http_request("POST", f"{api}/api/gate/pause")
        for seq in range(4, 8):
            br.send(seq)
        wait_backlog(api, br_key, 4, timeout=args.wait_timeout)

        down_b = http_request("POST", f"{api}/api/links/{br_failed}/down")
        mig = {m["flow"]: m for m in down_b["migrated"]}
        chk.check("BR 在 B 路断开时被迁移到另一线路",
                  mig.get(br_key, {}).get("to") == br_target, str(mig.get(br_key)))
        fmap_after = {f["key"]: f for f in http_request("GET", f"{api}/api/flows")["flows"]}
        chk.check("故障线路上已无残留流",
                  all(f["active_link"] != br_failed for f in fmap_after.values()))
        chk.check("原本在健康线路上的流未被迁移（只迁故障线路上的流）",
                  all(fmap_after[k]["active_link"] == fmap_before[k]["active_link"] for k in healthy_keys),
                  f"healthy={[(k, fmap_before[k]['active_link'], fmap_after[k]['active_link']) for k in healthy_keys]}")

        http_request("POST", f"{api}/api/gate/resume")
        wait_flow_received(api, "BR", 8, timeout=args.wait_timeout)
        snap = received_snapshot(api)
        br_recs = flow_records(snap, "BR")
        br_new = [(l, r) for l, r in br_recs if l == br_target and r.get("seq") in range(4, 8)]
        br_old = [(l, r) for l, r in br_recs if l == br_failed and r.get("seq") in range(0, 4)]
        chk.check("BR 积包 4..7 经新线路有序实收",
                  [r["seq"] for _, r in br_new] == [4, 5, 6, 7], str([(l, r.get("seq")) for l, r in br_new]))
        chk.check("BR 切换前的 0..3 保留在原故障线路的实收记录中",
                  [r["seq"] for _, r in br_old] == [0, 1, 2, 3], str([(l, r.get("seq")) for l, r in br_old]))
        br_counter = Counter(r["seq"] for _, r in br_recs)
        chk.check("BR 全部 8 包每包恰好一次", len(br_recs) == 8 and all(br_counter[i] == 1 for i in range(8)),
                  str(dict(br_counter)))

        http_request("POST", f"{api}/api/links/{br_failed}/up")
        wait_flow_state(api, br_key, "active_link", br_failed, timeout=idle_timeout + 10)
        br.send(8)
        wait_flow_received(api, "BR", 9, timeout=args.wait_timeout)
        time.sleep(0.2)
        snap = received_snapshot(api)
        br8 = [(l, r) for l, r in flow_records(snap, "BR") if r.get("seq") == 8]
        chk.check(f"BR 恢复回切后 BR-8 经 {br_failed} 实收且仅一次",
                  len(br8) == 1 and br8[0][0] == br_failed, str([(l, r.get('seq')) for l, r in br8]))

        # ---- 6. 暂停/放行接口对新流的独立作用 --------------------------------
        chk.section("6. 暂停/放行接口对全新流的即时作用")
        keys_before_gf = flow_key_set(api)
        http_request("POST", f"{api}/api/gate/pause")
        gf = FlowSource("GF", args.ingest_host, args.ingest_port, args.bind_host)
        sources.append(gf)
        gf.send(0)
        gf_key = discover_new_key(api, keys_before_gf)
        wait_backlog(api, gf_key, 1, timeout=args.wait_timeout)
        time.sleep(0.3)
        chk.check("暂停时新流首包不发出", len(flow_records(received_snapshot(api), "GF")) == 0)
        http_request("POST", f"{api}/api/gate/resume")
        wait_flow_received(api, "GF", 1, timeout=args.wait_timeout)
        gf_recs = flow_records(received_snapshot(api), "GF")
        chk.check("放行后 GF-0 实收一次", len(gf_recs) == 1 and gf_recs[0][1]["seq"] == 0, str(gf_recs))

        # ---- 6b. 旁路采样：诊断端卡住时生产照常、停采冻结、迟到 ACK 无效 ----
        _sampling_section(chk, api, diag, args)

        # ---- 7. 最终聚合视图 --------------------------------------------------
        chk.section("7. 接口返回两路接收端实收顺序（最终快照）")
        snap = received_snapshot(api)
        for lid in ("A", "B"):
            node = snap["links"][lid]
            chk.check(f"接收端 {lid} 聚合节点 ok 且返回顺序数组",
                      node.get("ok") is True and isinstance(node.get("order"), list)
                      and node.get("count") == len(node["order"]),
                      f"ok={node.get('ok')} count={node.get('count')} returned={node.get('returned')}")
            seqs_by_flow: dict[str, list[int]] = {}
            for rec in node["order"]:
                seqs_by_flow.setdefault(rec.get("flow") or "?", []).append(rec.get("seq"))
            chk.info(f"链路 {lid} 实收 {node['count']} 包；各流序号: {seqs_by_flow}")

        final_status = http_request("GET", f"{api}/api/status")
        chk.info(f"最终转发计数: {final_status['stats']}")
        chk.check("转发侧无发送错误、无队列丢弃",
                  final_status["stats"]["send_errors"] == 0
                  and final_status["stats"]["dropped_queue_full"] == 0,
                  str(final_status["stats"]))

    except AssertionError as exc:
        chk.check("场景执行（等待条件）", False, str(exc))
    except Exception as exc:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        chk.check("场景执行（未预期异常）", False, repr(exc))
    finally:
        for src in sources:
            src.close()
        for src in _E2E_SOURCES:
            src.close()

    print("\n" + "=" * 64)
    print(f"E2E 结果: PASS={chk.passed}  FAIL={chk.failed}")
    if chk.failures:
        print("失败项:")
        for name, detail in chk.failures:
            print(f"  - {name} :: {detail}")
    print("=" * 64)
    return 1 if chk.failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
