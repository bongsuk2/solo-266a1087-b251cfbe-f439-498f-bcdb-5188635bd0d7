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
