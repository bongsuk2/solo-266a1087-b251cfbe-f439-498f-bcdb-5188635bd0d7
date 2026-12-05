"""FastAPI 路由与接收端服务的测试（TestClient + 真实 UDP 回环）。"""

from __future__ import annotations

import os
import socket
import time

# 必须在导入 app.* 之前设置：模块在导入时读取环境变量
os.environ.setdefault("INGEST_PORT", "0")
os.environ.setdefault("IDLE_TIMEOUT", "0.2")
os.environ.setdefault("REBALANCE_INTERVAL", "0.05")
os.environ.setdefault("LINK_A_HTTP_URL", "http://127.0.0.1:18081")
os.environ.setdefault("LINK_B_HTTP_URL", "http://127.0.0.1:18082")
os.environ.setdefault("RECEIVER_LINK", "T")
os.environ.setdefault("RECEIVER_UDP_PORT", "0")
os.environ.setdefault("DIAG_UDP_PORT", "19100")
os.environ.setdefault("DIAG_ACK_BIND_HOST", "127.0.0.1")
os.environ.setdefault("DIAG_ACK_BIND_PORT", "0")

from fastapi.testclient import TestClient  # noqa: E402

from app import control as control_mod  # noqa: E402
from app import receiver as receiver_mod  # noqa: E402


def test_control_api_routes_and_receiver_aggregation_degrades() -> None:
    with TestClient(control_mod.app) as client:
        assert client.get("/health").json()["ok"] is True
        status = client.get("/api/status").json()
        assert {l["id"] for l in status["links"]} == {"A", "B"}
        assert status["paused"] is False

        # 接收端未启动时聚合接口仍返回 200，且每路带 ok=false 与 error
        recv = client.get("/api/received").json()
        assert set(recv["links"]) == {"A", "B"}
        assert all(node["ok"] is False for node in recv["links"].values())

        # 闸门
        assert client.post("/api/gate/pause").json()["paused"] is True
        assert client.post("/api/gate", json={"paused": False}).json()["paused"] is False

        # 未知线路 404
        assert client.post("/api/links/C/down").status_code == 404

        # 断开/恢复
        down = client.post("/api/links/A/down").json()
        assert down["up"] is False
        up = client.post("/api/links/A/up").json()
        assert up["up"] is True

        # 重置
        r = client.post("/api/forward/reset")
        assert r.status_code == 200 and r.json()["ok"] is True
        assert client.get("/api/flows").json()["count"] == 0


def test_receiver_records_real_udp_order() -> None:
    with TestClient(receiver_mod.app) as client:
        health = client.get("/health").json()
        assert health["link"] == "T"
        sock = receiver_mod.state.transport.get_extra_info("socket")
        udp_port = sock.getsockname()[1]

        sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            for seq in range(3):
                sender.sendto(
                    f'{{"flow":"UT","seq":{seq},"label":"UT-{seq}"}}'.encode(),
                    ("127.0.0.1", udp_port),
                )
            deadline = time.time() + 5
            records = []
            while time.time() < deadline:
                records = client.get("/received").json()["order"]
                if len(records) == 3:
                    break
                time.sleep(0.05)
            assert [r["seq"] for r in records] == [0, 1, 2]
            assert [r["label"] for r in records] == ["UT-0", "UT-1", "UT-2"]
            reset = client.post("/reset").json()
            assert reset["count"] == 0
            assert client.get("/received").json()["order"] == []
        finally:
            sender.close()




def test_sampling_api_against_real_diag_receiver() -> None:
    """进程内端到端：真实 UDP 诊断接收端（可暂停）→ 生产照常 → 停采冻结 → 迟到 ACK 无效。"""
    import asyncio
    import base64
    import json
    import select

    from app.config import LinkEndpoint, Settings
    from app.forwarder import Forwarder, UdpLinkSender
    from app.receiver import DiagState

    class DiagAckProtocol(asyncio.DatagramProtocol):
        def __init__(self, state: DiagState) -> None:
            self.state = state

        def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
            self.state.handle(data, addr)

    async def scenario() -> None:
        loop = asyncio.get_running_loop()

        diag_state = DiagState()
        diag_transport, _ = await loop.create_datagram_endpoint(
            lambda: DiagAckProtocol(diag_state), local_addr=("127.0.0.1", 0))
        diag_state.transport = diag_transport
        diag_port = diag_transport.get_extra_info("socket").getsockname()[1]

        prod_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        prod_sock.bind(("127.0.0.1", 0))
        prod_sock.setblocking(False)
        prod_port = prod_sock.getsockname()[1]

        settings = Settings(
            ingest_host="127.0.0.1", ingest_port=0,
            idle_timeout=0.2, rebalance_interval=0.05,
            flow_queue_max=1000, trace_max=1000, gate_initially_paused=False,
            diag_host="127.0.0.1", diag_udp_port=diag_port,
            diag_http_url="http://127.0.0.1:0",
            diag_ack_bind_host="127.0.0.1", diag_ack_bind_port=0,
            links=(
                LinkEndpoint("A", "127.0.0.1", prod_port, "http://127.0.0.1:0"),
                LinkEndpoint("B", "127.0.0.1", prod_port, "http://127.0.0.1:0"),
            ),
        )
        fwd = Forwarder(settings, sender=UdpLinkSender())
        await fwd.start(start_ingest=False)

        def collect_prod() -> list[bytes]:
            got: list[bytes] = []
            while select.select([prod_sock], [], [], 0)[0]:
                data, _ = prod_sock.recvfrom(65535)
                got.append(data)
            return got

        try:
            diag_state.pause()  # 诊断端“卡住”：只积压，不回 ACK

            addr = ("10.9.9.9", 50001)
            started = await fwd.sampler.start_session("10.9.9.9", 50001, max_bytes=10_000)
            assert started["active"] is True

            from app.sampler import AlreadySamplingError
            try:
                await fwd.sampler.start_session("10.9.9.9", 50002, max_bytes=10)
                raise AssertionError("second session should be rejected")
            except AlreadySamplingError:
                pass

            # 暂停积压后放行：积压报文只有在成功发出后才镜像
            payloads = [f"SEQ-{i}-".ljust(100, "x").encode() for i in range(5)]
            fwd.pause()
            for p in payloads:
                fwd.ingest(p, addr)
            await asyncio.sleep(0.1)
            assert collect_prod() == []
            fwd.resume()

            got = []
            deadline = loop.time() + 3
            while loop.time() < deadline and fwd.flows["10.9.9.9:50001"].sent < 5:
                got.extend(collect_prod())
                await asyncio.sleep(0.01)
            got.extend(collect_prod())
            assert got == payloads
            assert fwd.stats.send_errors == 0

            # 诊断端卡住：镜像积压在诊断端，尚未 ACK；生产已全部完成
            deadline = loop.time() + 2
            while loop.time() < deadline and not diag_state.backlog:
                await asyncio.sleep(0.01)
            assert diag_state.counter == 0
            assert len(diag_state.backlog) == 5

            report = fwd.sampler.stop_session()
            frozen = json.dumps(report, sort_keys=True)
            assert report["confirmed_count"] == 0
            assert report["missing"]["unconfirmed"] == [0, 1, 2, 3, 4]
            old_session = report["session_id"]

            # 诊断端恢复：处理积压并回 ACK（对已停会话是迟到 ACK）
            drained = diag_state.resume()
            assert drained == 5
            await asyncio.sleep(0.2)
            assert diag_state.acked == 5
            assert fwd.sampler.late_acks_ignored_total >= 5
            assert json.dumps(fwd.sampler.last_report, sort_keys=True) == frozen

            # 新会话：旧会话迟到 ACK 不计入
            await fwd.sampler.start_session("10.9.9.9", 50001, max_bytes=1000)
            fwd.sampler.handle_ack(json.dumps({
                "type": "ack", "session": old_session, "tokens": [0, 1, 2, 3, 4]
            }).encode(), ("127.0.0.1", 1))
            assert fwd.sampler.samples()["confirmed_count"] == 0

            # 新会话正常确认：原始字节、flow_seq、实际出口均可核对
            fwd.ingest(b"NEW-RAW", addr)
            deadline = loop.time() + 3
            while loop.time() < deadline and fwd.sampler.samples()["confirmed_count"] < 1:
                await asyncio.sleep(0.01)
            samples = fwd.sampler.samples()
            assert samples["confirmed_count"] == 1, samples
            sample = samples["confirmed"][0]
            assert base64.b64decode(sample["raw_b64"]) == b"NEW-RAW"
            assert sample["flow_seq"] == 5
            assert sample["egress"]["udp_port"] == prod_port

            final = fwd.sampler.stop_session()
            assert final["confirmed_seqs"] == [5]

        finally:
            await fwd.stop()
            diag_transport.close()
            prod_sock.close()

    asyncio.run(scenario())
