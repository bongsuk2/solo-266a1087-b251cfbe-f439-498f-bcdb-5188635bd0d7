"""旁路采样器单元测试（FakeSender + FakeMirrorSender，不碰真实网络）。

覆盖需求关键语义：
- 只镜像成功交给生产套接字的报文，且只镜像被选中的流；
- 原始字节、流内序号、实际出口完整保留；
- 排队 + 未确认副本共用字节上限，空间不足记缺失；
- 诊断端卡住（镜像 worker 不推进）不影响生产发送；
- 停采立即冻结：未确认序号列为缺失；
- 迟到 ACK 不改变报告，也不计入下一次采样。
"""

from __future__ import annotations

import asyncio
import base64
import json
import unittest

from app.config import LinkEndpoint, Settings
from app.forwarder import FakeSender, Forwarder
from app.sampler import (AlreadySamplingError, FakeMirrorSender,
                         NoActiveSamplingError, Sampler)


def make_settings() -> Settings:
    return Settings(
        ingest_host="127.0.0.1",
        ingest_port=0,
        idle_timeout=0.2,
        rebalance_interval=0.05,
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


def envelope(fake: FakeMirrorSender, index: int) -> dict:
    return json.loads(fake.sent[index].decode("utf-8"))


class SamplerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.sender = FakeSender()
        self.mirror = FakeMirrorSender()
        self.sampler = Sampler(make_settings(), mirror_sender=self.mirror)
        self.fwd = Forwarder(make_settings(), sender=self.sender, sampler=self.sampler)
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

    def addr(self, port: int) -> tuple[str, int]:
        return ("10.0.0.1", port)

    async def _drain_mirror(self) -> None:
        """让镜像 worker 把 pending 全部发到 FakeMirrorSender 并记为 inflight。"""
        session = self.sampler.session
        await self.wait_until(
            lambda: not session.pending
            and len(session.inflight) + session.mirror_send_errors == session.enqueued
        )

    async def test_only_successful_packets_of_selected_flow_are_mirrored(self) -> None:
        flow_a = self.addr(50001)
        flow_b = self.addr(50002)
        await self.sampler.start_session("10.0.0.1", 50001, max_bytes=10_000)
        # 两条流都打；只有被选中的 50001 会被采样
        for i in range(3):
            self.fwd.ingest(f"a{i}".encode(), flow_a)
            self.fwd.ingest(f"b{i}".encode(), flow_b)
        await self.wait_until(lambda: self.sampler.session.candidates == 3)
        await self._drain_mirror()

        self.assertEqual(len(self.mirror.sent), 3)
        seqs = [envelope(self.mirror, i)["flow_seq"] for i in range(3)]
        self.assertEqual(seqs, [0, 1, 2])
        for i, env in enumerate(envelope(self.mirror, j) for j in range(3)):
            self.assertEqual(env["flow_key"], "10.0.0.1:50001")
            self.assertEqual(base64.b64decode(env["raw_b64"]), f"a{i}".encode())
            self.assertEqual(env["source"], {"ip": "10.0.0.1", "port": 50001})
            self.assertIn(env["egress"]["link"], ("A", "B"))
            self.assertEqual(env["egress"]["udp_port"], 9001 if env["egress"]["link"] == "A" else 9002)

    async def test_egress_reflects_actual_link_after_failover(self) -> None:
        addr = self.addr(50003)  # 第一条新流 -> A
        key = "10.0.0.1:50003"
        await self.sampler.start_session("10.0.0.1", 50003, max_bytes=10_000)
        self.fwd.ingest(b"x0", addr)
        await self.wait_until(lambda: self.fwd.flows[key].sent == 1)
        await self._drain_mirror()
        self.assertEqual(envelope(self.mirror, 0)["egress"]["link"], "A")

        self.fwd.set_link_down("A")
        self.fwd.ingest(b"x1", addr)
        await self.wait_until(lambda: self.fwd.flows[key].sent == 2)
        await self._drain_mirror()
        self.assertEqual(envelope(self.mirror, 1)["egress"]["link"], "B")

    async def test_budget_shared_by_pending_and_unconfirmed(self) -> None:
        addr = self.addr(50004)
        await self.sampler.start_session("10.0.0.1", 50004, max_bytes=10)  # 每包 2 字节
        for i in range(10):  # 10 个 * 2 = 20 字节 > 10
            self.fwd.ingest(f"z{i}".encode(), addr)
        await self.wait_until(lambda: self.fwd.flows["10.0.0.1:50004"].sent == 10)
        st = self.sampler.status()
        self.assertEqual(len(st["missing"]["space"]), 5)   # 0..4 入预算，5..9 缺
        self.assertEqual(st["missing"]["space"], [5, 6, 7, 8, 9])
        self.assertEqual(st["budget"]["used_bytes"], 10)
        await self._drain_mirror()
        # 未确认的 5 个副本仍占用预算
        self.assertEqual(self.sampler.status()["budget"]["used_bytes"], 10)

        # 确认后释放预算
        session = self.sampler.session
        self.sampler.handle_ack(json.dumps({
            "type": "ack", "session": session.session_id, "tokens": [0, 1]
        }).encode(), ("127.0.0.1", 9))
        self.assertEqual(self.sampler.status()["budget"]["used_bytes"], 6)
        self.assertEqual(self.sampler.samples()["confirmed_count"], 2)

    async def test_stuck_diag_does_not_block_production(self) -> None:
        addr = self.addr(50005)
        await self.sampler.start_session("10.0.0.1", 50005, max_bytes=1000)
        # 模拟诊断端卡住：镜像 worker 尚未运行——先暂停它，让 pending 堆积
        session = self.sampler.session
        session.worker.cancel()  # 停止镜像 worker，镜像永远发不出去
        await asyncio.sleep(0)
        for i in range(20):
            self.fwd.ingest(f"d{i}".encode(), addr)
        # 生产转发必须全部完成，即使镜像一个都没发出去
        await self.wait_until(lambda: self.fwd.flows["10.0.0.1:50005"].sent == 20)
        self.assertEqual([d for _, d in self.sender.sent], [f"d{i}".encode() for i in range(20)])
        self.assertEqual(self.fwd.stats.send_errors, 0)
        self.assertEqual(len(session.pending), 20)  # 镜像仍在采样侧堆积
        self.assertEqual(self.mirror.sent, [])

    async def test_stop_freezes_report_and_late_acks_are_inert(self) -> None:
        addr = self.addr(50006)
        await self.sampler.start_session("10.0.0.1", 50006, max_bytes=1000)
        session = self.sampler.session
        for i in range(3):
            self.fwd.ingest(f"s{i}".encode(), addr)
        await self.wait_until(lambda: self.fwd.flows["10.0.0.1:50006"].sent == 3)
        await self._drain_mirror()
        self.assertEqual(len(session.inflight), 3)

        report = self.sampler.stop_session()
        self.assertTrue(report["frozen"])
        self.assertEqual(report["confirmed_count"], 0)
        self.assertEqual(report["missing"]["unconfirmed"], [0, 1, 2])
        snapshot = json.dumps(report, sort_keys=True)

        # 迟到的 ACK：不改变报告
        self.sampler.handle_ack(json.dumps({
            "type": "ack", "session": session.session_id, "tokens": [0, 1, 2]
        }).encode(), ("127.0.0.1", 9))
        self.assertEqual(json.dumps(self.sampler.last_report, sort_keys=True), snapshot)
        self.assertGreaterEqual(self.sampler.late_acks_ignored_total, 1)

    async def test_late_ack_not_counted_in_next_session(self) -> None:
        addr = self.addr(50007)
        await self.sampler.start_session("10.0.0.1", 50007, max_bytes=1000)
        old_session = self.sampler.session
        self.fwd.ingest(b"n0", addr)
        await self.wait_until(lambda: self.sampler.session.candidates == 1)
        await self._drain_mirror()
        self.sampler.stop_session()

        # 新会话
        await self.sampler.start_session("10.0.0.1", 50007, max_bytes=500)
        new_session = self.sampler.session
        self.assertNotEqual(old_session.session_id, new_session.session_id)
        self.assertEqual(self.sampler.samples()["confirmed_count"], 0)
        # 旧会话的迟到 ACK 不得被新会话计入
        self.sampler.handle_ack(json.dumps({
            "type": "ack", "session": old_session.session_id, "tokens": [0]
        }).encode(), ("127.0.0.1", 9))
        self.assertEqual(self.sampler.samples()["confirmed_count"], 0)
        self.assertEqual(new_session.confirmed_count, 0)
        self.assertEqual(new_session.used_bytes, 0)

    async def test_single_session_enforced(self) -> None:
        await self.sampler.start_session("10.0.0.1", 50008, max_bytes=100)
        with self.assertRaises(AlreadySamplingError):
            await self.sampler.start_session("10.0.0.1", 50009, max_bytes=100)
        self.sampler.stop_session()
        with self.assertRaises(NoActiveSamplingError):
            self.sampler.stop_session()
        # 停止后可以启动下一条
        await self.sampler.start_session("10.0.0.1", 50009, max_bytes=100)

    async def test_mirror_send_failure_marks_missing_and_frees_budget(self) -> None:
        addr = self.addr(50010)
        self.mirror.fail = True
        await self.sampler.start_session("10.0.0.1", 50010, max_bytes=10)
        for i in range(3):
            self.fwd.ingest(f"e{i}".encode(), addr)
        await self.wait_until(lambda: self.sampler.session.candidates == 3)
        await self.wait_until(lambda: not self.sampler.session.pending)
        st = self.sampler.status()
        self.assertEqual(st["missing"]["mirror_error"], [0, 1, 2])
        self.assertEqual(st["budget"]["used_bytes"], 0)  # 失败副本释放了预算
        self.assertEqual(self.sampler.session.mirror_send_errors, 3)


    async def test_failed_production_send_is_not_mirrored(self) -> None:
        """未成功交给生产套接字的报文不得进入镜像，也不计为采样候选。"""
        addr = self.addr(50011)
        self.sender.fail_link = "A"          # 第一条新流 -> A，发送失败
        await self.sampler.start_session("10.0.0.1", 50011, max_bytes=1000)
        self.fwd.ingest(b"f0", addr)
        await self.wait_until(lambda: self.fwd.flows["10.0.0.1:50011"].send_errors == 1)
        await asyncio.sleep(0.1)
        self.assertEqual(self.sampler.session.candidates, 0)
        self.assertEqual(self.mirror.sent, [])
        self.assertEqual(self.sampler.status()["budget"]["used_bytes"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
