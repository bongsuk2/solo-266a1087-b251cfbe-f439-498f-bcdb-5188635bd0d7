#!/usr/bin/env python3
"""旁路采样演示：诊断端卡住时生产照常转发，停采冻结报告，迟到 ACK 无效。

场景（仅标准库，针对 Compose 或 scripts/local_stack.sh 启动的栈）：

1. 新建设备流来源 (ip, port)，并在转发器中发现其 flow key；
2. ``POST /api/sampling/start`` 选该流并给定字节上限；
3. ``POST /api/diag/pause`` 让独立诊断端“卡住”（只积压、不回 ACK）；
4. 该流继续发 N 个报文：``GET /api/received`` 证明**生产转发照常**、两路全部实收；
5. 采样中 ``GET /api/sampling`` 显示预算被占用、确认数为 0；
6. ``POST /api/sampling/stop`` 立即得到冻结报告，尚未确认的序号列为
   ``missing.unconfirmed``；
7. ``POST /api/diag/resume`` 处理积压并回 ACK（此刻都是迟到 ACK）：
   报告必须与冻结时**逐字节相同**；
8. 再开一次采样：旧会话迟到 ACK 不得计入新会话。

用法（Compose 默认端口）::

    python3 scripts/sampling_demo.py --api-base http://127.0.0.1:8000 \\
        --diag-base http://127.0.0.1:8083 --ingest-host 127.0.0.1 --ingest-port 5000

退出码 0 表示全部演示断言通过。
"""

from __future__ import annotations

import argparse
import json
import socket
import time
import urllib.error
import urllib.request
from typing import Any

PASS = 0
FAIL = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  \033[32m[PASS]\033[0m {name}")
    else:
        FAIL += 1
        print(f"  \033[31m[FAIL]\033[0m {name} | {detail}")


def info(msg: str) -> None:
    print(f"  \033[36m[INFO]\033[0m {msg}")


def http(method: str, url: str, body: dict[str, Any] | None = None,
         timeout: float = 8.0) -> Any:
    data = None
    headers: dict[str, str] = {}
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
        return json.loads(resp.read().decode())


def wait_for(desc: str, predicate, timeout: float = 20.0):
    deadline = time.monotonic() + timeout
    last: Exception | None = None
    while time.monotonic() < deadline:
        try:
            val = predicate()
            if val:
                return val
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(0.1)
    raise AssertionError(f"timeout waiting for {desc} ({last!r})")


def count_processed(api: str, labels: set[str]) -> tuple[int, list[int]]:
    """统计两路生产接收端已实收的本次演示报文数与其 JSON seq。"""
    snap = http("GET", f"{api}/api/received")
    total = 0
    seqs: list[int] = []
    for lid in ("A", "B"):
        node = snap["links"][lid]
        if not node.get("ok"):
            continue
        for rec in node["order"]:
            if rec.get("label") in labels:
                total += 1
                seqs.append(rec.get("seq"))
    return total, seqs


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--api-base", default="http://127.0.0.1:8000")
    ap.add_argument("--diag-base", default="http://127.0.0.1:8083")
    ap.add_argument("--ingest-host", default="127.0.0.1")
    ap.add_argument("--ingest-port", type=int, default=5000)
    ap.add_argument("--bind-host", default="127.0.0.1")
    ap.add_argument("--count", type=int, default=8, help="采样窗口内发送的报文数")
    ap.add_argument("--payload-size", type=int, default=40)
    ap.add_argument("--max-bytes", type=int, default=10_000)
    args = ap.parse_args()

    api = args.api_base.rstrip("/")
    diag = args.diag_base.rstrip("/")

    print("=== 0. 就绪检查与清场 ===")
    check("控制面 /health", http("GET", f"{api}/health")["ok"] is True)
    check("诊断端 /health 且为 diag 模式", http("GET", f"{diag}/health")["mode"] == "diag")
    try:
        http("POST", f"{api}/api/sampling/stop")  # 清理可能的残留会话
    except urllib.error.HTTPError:
        pass
    http("POST", f"{api}/api/receivers/reset")
    http("POST", f"{diag}/reset")

    run_id = f"{int(time.time() * 1000) % 10**9}"
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((args.bind_host, 0))
    local_ip, local_port = sock.getsockname()

    def payload(seq: int) -> bytes:
        return json.dumps({
            "flow": "SAMP",
            "seq": seq,
            "label": f"SAMP-{run_id}-{seq}",
            "pad": "x" * args.payload_size,
        }).encode()

    def send(seq: int) -> None:
        sock.sendto(payload(seq), (args.ingest_host, args.ingest_port))

    # 用首包建立流，并通过流表差集拿到服务端真实 flow key（兼容 Docker NAT）
    before_keys = {f["key"] for f in http("GET", f"{api}/api/flows")["flows"]}
    send(0)
    key = wait_for("forwarder 发现新流", lambda: next(
        (k for k in {f["key"] for f in http("GET", f"{api}/api/flows")["flows"]} - before_keys),
        None), timeout=10)
    info(f"采样流服务端 key={key}（客户端本地 {local_ip}:{local_port}）")

    print("\n=== 1. 启动旁路采样（按来源地址+端口选流，字节上限）===")
    started = http("POST", f"{api}/api/sampling/start",
                   {"source_ip": local_ip, "source_port": local_port,
                    "max_bytes": args.max_bytes})
    s0 = started["sampling"]
    check("采样启动且绑定到该流", s0["flow_key"] == key and s0["active"] is True, str(s0))
    check("启动时给定字节上限", s0["budget"]["max_bytes"] == args.max_bytes)
    session1 = s0["session_id"]
    try:
        http("POST", f"{api}/api/sampling/start",
             {"source_ip": local_ip, "source_port": local_port + 1, "max_bytes": 100})
        check("同一时间只允许一条采样（第二条被拒绝）", False, "second start accepted")
    except urllib.error.HTTPError as exc:
        check("同一时间只允许一条采样（第二条被拒绝）", exc.code == 409, f"status={exc.code}")

    print("\n=== 2. 诊断端卡住（暂停处理与 ACK），生产转发照常 ===")
    http("POST", f"{diag}/diag/pause")
    labels = {f"SAMP-{run_id}-{i}" for i in range(args.count)}  # 序号 0..count-1
    t0 = time.monotonic()
    for i in range(1, args.count):
        send(i)

    def _prod_ready() -> bool:
        total, _ = count_processed(api, labels)
        return total >= args.count

    wait_for("生产两路全部实收本次演示报文", _prod_ready, timeout=20)
    elapsed = time.monotonic() - t0
    total, seqs = count_processed(api, labels)
    check(f"诊断端卡住时生产两路仍实收 {args.count} 包（{elapsed:.3f}s）",
          total == args.count, f"total={total} seqs={seqs}")
    check("生产侧报文序号 0..N-1 有序",
          sorted(s for s in seqs if isinstance(s, int)) == list(range(args.count)), str(seqs))

    st = http("GET", f"{api}/api/sampling")
    check("采样中状态 active=true 且为同一会话",
          st["active"] is True and st["session_id"] == session1)
    check("诊断端卡住时确认样本为 0", st["confirmed_count"] == 0, str(st["confirmed_count"]))
    check("排队/未确认副本占用字节预算",
          st["budget"]["used_bytes"] > 0 or len(st["missing"]["space"]) > 0, str(st["budget"]))
    info(f"采样预算: {st['budget']}")
    diag_st = http("GET", f"{diag}/diag/status")
    info(f"诊断端: paused={diag_st['paused']} backlog={diag_st['backlog']} "
         f"sample_count={diag_st['sample_count']} ack_count={diag_st['ack_count']}")
    check("诊断端处于卡住状态且积压镜像",
          diag_st["paused"] is True and diag_st["backlog"] > 0, str(diag_st))

    print("\n=== 3. 停采：立即冻结，未确认序号列为缺失 ===")
    report = http("POST", f"{api}/api/sampling/stop")["report"]
    frozen_blob = json.dumps(report, sort_keys=True)
    check("停采响应即冻结报告", report["frozen"] is True and report["active"] is False)
    check("停采时已确认样本为 0", report["confirmed_count"] == 0, str(report["confirmed_count"]))
    # 采样窗口内成功转发的 1..count-1，其镜像尚未被 ACK
    check("未确认序号完整列为 missing.unconfirmed",
          report["missing"]["unconfirmed"] == list(range(1, args.count)),
          f"unconfirmed={report['missing']['unconfirmed']} "
          f"space={report['missing']['space']} errors={report['missing']['mirror_error']}")
    info(f"冻结报告摘要: candidates={report['candidates']} "
         f"confirmed={report['confirmed_count']} missing={report['missing']}")

    print("\n=== 4. 诊断端恢复：迟到 ACK 不改变报告 ===")
    resumed = http("POST", f"{diag}/diag/resume")
    info(f"诊断端恢复处理积压 {resumed['drained']} 条，ack_count={resumed['ack_count']}")
    check("诊断端处理了积压镜像", resumed["drained"] > 0, str(resumed["drained"]))
    time.sleep(0.3)
    rep_now = http("GET", f"{api}/api/sampling/report")["report"]
    check("迟到 ACK 后冻结报告逐字节不变", json.dumps(rep_now, sort_keys=True) == frozen_blob)
    late = http("GET", f"{api}/api/sampling")["late_acks_ignored_total"]
    check("迟到 ACK 被计数并忽略", late >= resumed["drained"], f"late_ignored={late}")

    print("\n=== 5. 下一次采样不会计入旧会话的迟到 ACK ===")
    started2 = http("POST", f"{api}/api/sampling/start",
                    {"source_ip": local_ip, "source_port": local_port,
                     "max_bytes": 2000})
    session2 = started2["sampling"]["session_id"]
    check("第二次采样使用新会话 id", session2 != session1)
    send(args.count)  # 流内下一序号
    wait_for("新会话确认 1 个样本",
             lambda: http("GET", f"{api}/api/sampling")["confirmed_count"] >= 1, timeout=10)
    live = http("GET", f"{api}/api/sampling")
    check("新会话只确认了新报文且带原始字节与实际出口",
          live["confirmed_count"] == 1
          and live["confirmed"][0]["raw_b64"]
          and live["confirmed"][0]["egress"]["link"] in ("A", "B"),
          str(live["confirmed"][:1]))
    rep2 = http("POST", f"{api}/api/sampling/stop")["report"]
    check("新会话确认序号为 N，旧会话迟到 ACK 未被计入",
          rep2["confirmed_seqs"] == [args.count], str(rep2["confirmed_seqs"]))

    sock.close()
    print("\n" + "=" * 64)
    print(f"采样演示结果: PASS={PASS}  FAIL={FAIL}")
    print("=" * 64)
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())
