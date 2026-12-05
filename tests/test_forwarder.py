"""Forwarder 核心语义单元测试（不依赖真实 UDP 端口，使用 FakeSender）。

运行：/tmp/gsbvenv/bin/python -m pytest tests/ -v
"""

from __future__ import annotations

import asyncio
import unittest

from app.config import LinkEndpoint, Settings
from app.forwarder import FakeSender, Forwarder


def make_settings(idle_timeout: float = 0.2, interval: float = 0.05) -> Settings:
    return Settings(
        ingest_host="127.0.0.1",
        ingest_port=0,
        idle_timeout=idle_timeout,
        rebalance_interval=interval,
        flow_queue_max=1000,
        trace_max=1000,
        gate_initially_paused=False,
        diag_host="127.0.0.1",
        diag_udp_port=9100,
        diag_http_url="http://127.0.0.1:8083",
        diag_ack_bind_host="127.0.0.1",
        diag_ack_bind_port=0,
        links=(
            LinkEndpoint("A", "127.0.0.1", 9001, "http://127.0.0.1:8081"),
            LinkEndpoint("B", "127.0.0.1", 9002, "http://127.0.0.1:8082"),
        ),
    )


class ForwarderCoreTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.sender = FakeSender()
        self.fwd = Forwarder(make_settings(), sender=self.sender)
        await self.fwd.start(start_ingest=False)

    async def asyncTearDown(self) -> None:
        await self.fwd.stop()

    async def wait_until(self, predicate, timeout: float = 3.0) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            if predicate():
                return
            await asyncio.sleep(0.01)
        raise AssertionError("condition not met before timeout")

    def addr(self, last: int = 1) -> tuple[str, int]:
        return ("10.0.0.1", 40000 + last)

    async def test_new_flows_round_robin_between_available_links(self) -> None:
        self.fwd.ingest(b"f1-0", self.addr(1))
        self.fwd.ingest(b"f2-0", self.addr(2))
        self.fwd.ingest(b"f3-0", self.addr(3))
        self.assertEqual(self.fwd.flows["10.0.0.1:40001"].home_link, "A")
        self.assertEqual(self.fwd.flows["10.0.0.1:40002"].home_link, "B")
        self.assertEqual(self.fwd.flows["10.0.0.1:40003"].home_link, "A")

    async def test_pause_accumulates_and_failover_moves_queue_once_in_order(self) -> None:
        addr = self.addr(7)
        key = "10.0.0.1:40007"
        self.fwd.pause()
        for i in range(5):
            self.fwd.ingest(f"p{i}".encode(), addr)
        flow = self.fwd.flows[key]
        await self.wait_until(lambda: flow.backlog == 5)
        self.assertEqual(self.sender.sent, [])  # 暂停期间不出包

        resp = self.fwd.set_link_down("A")  # 该流轮选归属 A
        self.assertEqual(flow.active_link, "B")
        self.assertEqual(resp["migrated"][0]["flow"], key)
        self.assertEqual(resp["migrated"][0]["to"], "B")

        self.fwd.resume()
        await self.wait_until(lambda: flow.sent == 5)

        # 每包恰好一次、全部走 B、顺序与入队一致
        self.assertEqual(len(self.sender.sent), 5)
        self.assertEqual([link for link, _ in self.sender.sent], ["B"] * 5)
        self.assertEqual([data for _, data in self.sender.sent], [b"p0", b"p1", b"p2", b"p3", b"p4"])
        self.assertEqual(flow.migrations, 1)

    async def test_recovery_keeps_current_link_until_drained_and_idle_timeout(self) -> None:
        addr = self.addr(8)
        key = "10.0.0.1:40008"
        self.fwd.pause()
        for i in range(4):
            self.fwd.ingest(f"q{i}".encode(), addr)
        flow = self.fwd.flows[key]
        await self.wait_until(lambda: flow.backlog == 4)

        self.fwd.set_link_down("A")
        self.fwd.resume()
        await self.wait_until(lambda: flow.sent == 4)  # 积包在 B 上排空，idle_since 此时开始
        self.assertEqual(flow.active_link, "B")

        self.fwd.set_link_up("A")
        self.assertEqual(flow.active_link, "B")  # 恢复瞬间不回切
        await asyncio.sleep(0.1)                   # 小于 idle_timeout=0.2s
        self.assertEqual(flow.active_link, "B")

        await self.wait_until(lambda: flow.active_link == "A", timeout=3.0)
        self.assertGreaterEqual(self.fwd.stats.flows_rerouted, 1)

        # 回切后的新报文走归属线路 A
        self.fwd.ingest(b"q4", addr)
        await self.wait_until(lambda: flow.sent == 5)
        self.assertEqual(self.sender.sent[-1], ("A", b"q4"))
        # 轨迹中 4 个走 B、1 个走 A，无重复
        links = [e["link"] for e in self.fwd.trace if e["flow_key"] == key]
        self.assertEqual(links, ["B", "B", "B", "B", "A"])

    async def test_only_flows_on_failed_link_are_migrated(self) -> None:
        a_addr, b_addr = self.addr(11), self.addr(12)
        self.fwd.ingest(b"on-a", a_addr)  # 第 1 条流 -> A
        self.fwd.ingest(b"on-b", b_addr)  # 第 2 条流 -> B
        fa = self.fwd.flows["10.0.0.1:40011"]
        fb = self.fwd.flows["10.0.0.1:40012"]
        self.assertEqual((fa.active_link, fb.active_link), ("A", "B"))

        resp = self.fwd.set_link_down("B")
        migrated = {m["flow"] for m in resp["migrated"]}
        self.assertEqual(migrated, {"10.0.0.1:40012"})  # 只迁 B 上的流
        self.assertEqual(fa.active_link, "A")           # A 上的流不动
        self.assertEqual(fb.active_link, "A")          # B 上的流迁到唯一可用 A

    async def test_all_links_down_buffers_then_drains_on_recovery_once(self) -> None:
        self.fwd.set_link_down("A")
        self.fwd.set_link_down("B")
        addr = self.addr(13)
        self.fwd.ingest(b"held", addr)
        flow = self.fwd.flows["10.0.0.1:40013"]

        await asyncio.sleep(0.2)
        self.assertEqual(self.sender.sent, [])  # 无可用线路，报文等待
        self.assertEqual(flow.sent, 0)

        self.fwd.set_link_up("A")
        await self.wait_until(lambda: len(self.sender.sent) == 1)
        self.assertEqual(self.sender.sent, [("A", b"held")])
        await asyncio.sleep(0.1)
        self.assertEqual(len(self.sender.sent), 1)  # 不重复发送

    async def test_reset_runtime_clears_state(self) -> None:
        self.fwd.ingest(b"x", self.addr(20))
        await self.wait_until(lambda: self.fwd.stats.ingested == 1)
        self.fwd.set_link_down("A")
        self.fwd.pause()
        self.fwd.reset_runtime()
        self.assertEqual(self.fwd.flows, {})
        self.assertEqual(len(self.fwd.trace), 0)
        self.assertEqual(self.fwd.stats.ingested, 0)
        self.assertTrue(self.fwd.links["A"].up)
        self.assertFalse(self.fwd.paused)


if __name__ == "__main__":
    unittest.main(verbosity=2)
