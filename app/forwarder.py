"""本地 UDP 转发器核心。

语义保证（与需求逐条对应）：

1. 流（flow）= 设备来源 ``(源 IP, 源端口)``；每条流一个 ``asyncio.Queue`` 和一个
   专属 worker，单消费者严格按入队顺序发送，因此**同一流严格 FIFO**，不同流的
   worker 并发运行、报文可以交错。
2. 新流在当前**可用（up）线路**之间按轮询（round-robin）选择归属线路 ``home_link``。
3. 全局出包闸门 ``gate``：``pause()`` 后 worker 不再发往任何线路，报文在流队列中
   积包；``resume()`` 后按序放行。
4. 模拟某条线路断开（``set_link_down``）时，**只迁移 active_link 落在故障线路上的
   流**到另一条可用线路；流队列是 per-flow 的，队列里尚未发出的报文随流改走新线路，
   每个报文只被 worker 取出一次、发送一次（无重发、无复制）。
5. 线路恢复（``set_link_up``）后不立刻回迁：流继续走当前线路；后台巡检只对
   ``backlog == 0``（队列及 worker 在手报文均已发完）且持续空闲达到
   ``idle_timeout`` 的流，把路由重新选回建流时轮询确定的归属线路（home）。
6. 若两条线路同时不可用，worker 会在发送前等待，报文留在流处理管线中不丢失；
   任一线路恢复后继续按序发出。

所有状态都在同一 asyncio 事件循环线程内修改；API 处理函数与 UDP 回调都运行在
该循环上，状态切换方法为同步原子操作。
"""

from __future__ import annotations

import asyncio
import itertools
import logging
import socket
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Protocol

from .config import LinkEndpoint, Settings
from .sampler import Sampler

log = logging.getLogger("gsb.forwarder")


# --------------------------------------------------------------------------- #
# 数据结构
# --------------------------------------------------------------------------- #

@dataclass
class Packet:
    """一个入站 UDP 报文。"""

    data: bytes
    source: tuple[str, int]
    flow_seq: int          # 同一流内的入队序号（从 0 开始，单调）
    global_seq: int        # 进程内全局入站序号
    enqueued_at: float     # monotonic 时间


@dataclass
class LinkState:
    endpoint: LinkEndpoint
    up: bool = True
    sent: int = 0
    send_errors: int = 0
    down_at: float | None = None
    up_at: float | None = None


@dataclass
class FlowState:
    key: str                              # "ip:port"
    source: tuple[str, int]
    home_link: str                        # 建流时轮选确定的归属线路
    active_link: str                      # 当前实际发送线路
    queue: asyncio.Queue[Packet]
    enqueue_seq: int = 0
    backlog: int = 0                      # 已入队但尚未完成发送的报文数（含 worker 已取出待发）
    ingested: int = 0
    sent: int = 0
    send_errors: int = 0
    migrations: int = 0
    created_at: float = field(default_factory=time.monotonic)
    last_enqueue_at: float = field(default_factory=time.monotonic)
    last_sent_at: float | None = None
    last_link: str | None = None
    idle_since: float | None = None       # backlog 首次归 0 的时刻；有新报文时清空
    worker: asyncio.Task[None] | None = None


@dataclass
class ForwarderStats:
    ingested: int = 0
    sent: int = 0
    send_errors: int = 0
    dropped_queue_full: int = 0
    flows_created: int = 0
    flows_migrated: int = 0       # 故障迁移次数（按流计）
    flows_rerouted: int = 0       # 恢复后空闲回切次数


class Sender(Protocol):
    """UDP 发送抽象，便于单元测试注入假发送器。"""

    def send(self, link_id: str, host: str, port: int, data: bytes) -> None: ...

    def close(self) -> None: ...


class UdpLinkSender:
    """真实 UDP 发送器：每条线路一个无连接 socket，地址缓存（DNS 只解析一次）。

    ``sendto`` 对小数据报是非阻塞系统调用；在本场景（遥测小包、本机/容器网络）
    直接在事件循环中调用即可，避免线程跳转带来的额外排序不确定性。
    """

    def __init__(self) -> None:
        self._socks: dict[str, socket.socket] = {}
        self._addrs: dict[str, tuple[str, int]] = {}

    def _resolve(self, link_id: str, host: str, port: int) -> tuple[str, int]:
        cached = self._addrs.get(link_id)
        if cached is not None:
            return cached
        infos = socket.getaddrinfo(host, port, family=socket.AF_INET, type=socket.SOCK_DGRAM)
        addr = infos[0][4]  # type: ignore[return-value]
        self._addrs[link_id] = (addr[0], addr[1])
        return self._addrs[link_id]

    def send(self, link_id: str, host: str, port: int, data: bytes) -> None:
        sock = self._socks.get(link_id)
        if sock is None:
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self._socks[link_id] = sock
        addr = self._resolve(link_id, host, port)
        sock.sendto(data, addr)

    def close(self) -> None:
        for sock in self._socks.values():
            try:
                sock.close()
            except OSError:
                pass
        self._socks.clear()


class FakeSender:
    """测试用：记录每次发送，不碰网络。"""

    def __init__(self) -> None:
        self.sent: list[tuple[str, bytes]] = []
        self.fail_link: str | None = None

    def send(self, link_id: str, host: str, port: int, data: bytes) -> None:
        if self.fail_link == link_id:
            raise OSError(f"fake send failure on {link_id}")
        self.sent.append((link_id, data))

    def close(self) -> None:  # pragma: no cover - 测试桩
        pass


# --------------------------------------------------------------------------- #
# 入站 UDP 协议
# --------------------------------------------------------------------------- #

class IngestProtocol(asyncio.DatagramProtocol):
    def __init__(self, forwarder: "Forwarder") -> None:
        self._forwarder = forwarder

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        try:
            self._forwarder.ingest(data, addr)
        except Exception:  # noqa: BLE001 - 接收回调绝不能抛掉协议
            log.exception("ingest failed for %s", addr)

    def error_received(self, exc: Exception) -> None:  # pragma: no cover
        log.warning("ingest UDP error: %r", exc)


# --------------------------------------------------------------------------- #
# 转发器主体
# --------------------------------------------------------------------------- #

class Forwarder:
    def __init__(self, settings: Settings, sender: Sender | None = None,
                 sampler: Sampler | None = None) -> None:
        self.settings = settings
        self.sender: Sender = sender or UdpLinkSender()
        # 旁路采样器独立于生产发送路径：生产 worker 成功发送后只做一次 O(1) 复制，
        # 采样侧发送失败/诊断端卡住都不会阻塞或影响生产转发。
        self.sampler: Sampler = sampler or Sampler(settings)

        self.links: dict[str, LinkState] = {ep.id: LinkState(endpoint=ep) for ep in settings.links}
        self.link_order: list[str] = [ep.id for ep in settings.links]

        self.flows: dict[str, FlowState] = {}
        self.stats = ForwarderStats()

        # gate：set = 放行；clear = 暂停出包
        self.gate = asyncio.Event()
        if settings.gate_initially_paused:
            self.gate.clear()
        else:
            self.gate.set()

        self._new_flow_rr = itertools.count()   # 新流轮选计数器
        self._failover_rr = itertools.count()   # 故障迁移目标轮选计数器
        self._global_seq = itertools.count()
        self._trace_seq = itertools.count()
        self.trace: deque[dict[str, Any]] = deque(maxlen=settings.trace_max)

        self._rebalancer_task: asyncio.Task[None] | None = None
        self._ingest_transport: asyncio.DatagramTransport | None = None
        self._started = False

    # ------------------------------------------------------------------ #
    # 生命周期
    # ------------------------------------------------------------------ #

    async def start(self, start_ingest: bool = True) -> None:
        if self._started:
            return
        loop = asyncio.get_running_loop()
        self._rebalancer_task = asyncio.create_task(
            self._rebalance_loop(), name="gsb-rebalancer"
        )
        if start_ingest:
            protocol = IngestProtocol(self)
            transport, _ = await loop.create_datagram_endpoint(
                lambda: protocol,
                local_addr=(self.settings.ingest_host, self.settings.ingest_port),
            )
            self._ingest_transport = transport
        self._started = True
        log.info(
            "forwarder started: ingest udp %s:%s, links=%s, idle_timeout=%.2fs",
            self.settings.ingest_host,
            self.settings.ingest_port,
            [(lid, self.links[lid].endpoint.host, self.links[lid].endpoint.udp_port,
              "up" if self.links[lid].up else "down") for lid in self.link_order],
            self.settings.idle_timeout,
        )

    async def stop(self) -> None:
        if self._rebalancer_task is not None:
            self._rebalancer_task.cancel()
            try:
                await self._rebalancer_task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
            self._rebalancer_task = None
        if self._ingest_transport is not None:
            self._ingest_transport.close()
            self._ingest_transport = None
        for flow in list(self.flows.values()):
            if flow.worker is not None:
                flow.worker.cancel()
        for flow in list(self.flows.values()):
            if flow.worker is not None:
                try:
                    await flow.worker
                except (asyncio.CancelledError, Exception):  # noqa: BLE001
                    pass
        self.sender.close()
        await self.sampler.close()
        self._started = False

    # ------------------------------------------------------------------ #
    # 闸门
    # ------------------------------------------------------------------ #

    def pause(self) -> None:
        self.gate.clear()
        log.info("egress gate PAUSED")

    def resume(self) -> None:
        self.gate.set()
        log.info("egress gate RESUMED")

    @property
    def paused(self) -> bool:
        return not self.gate.is_set()

    # ------------------------------------------------------------------ #
    # 线路状态
    # ------------------------------------------------------------------ #

    def available_links(self) -> list[str]:
        return [lid for lid in self.link_order if self.links[lid].up]

    def _round_robin(self, counter: itertools.count, candidates: list[str]) -> str | None:
        if not candidates:
            return None
        idx = next(counter)
        return candidates[idx % len(candidates)]

    def set_link_down(self, link_id: str) -> dict[str, Any]:
        """模拟一条上联断开：只迁移当前活跃在线路 ``link_id`` 上的流。"""
        link = self.links.get(link_id)
        if link is None:
            raise KeyError(link_id)
        link.up = False
        link.down_at = time.monotonic()

        migrated: list[dict[str, Any]] = []
        for flow in self.flows.values():
            if flow.active_link != link_id:
                continue  # 不动其他线路上的流
            target = self._round_robin(
                self._failover_rr, [lid for lid in self.available_links() if lid != link_id]
            )
            item = {
                "flow": flow.key,
                "from": link_id,
                "to": target,
                "backlog": flow.backlog,
                "queue_size": flow.queue.qsize(),
            }
            if target is not None:
                flow.active_link = target
                flow.migrations += 1
                self.stats.flows_migrated += 1
                item["action"] = "migrated"
            else:
                # 没有任何可用线路：保持现状，worker 会等待线路恢复
                item["action"] = "waiting_for_link"
            migrated.append(item)
        log.warning("link %s DOWN; affected flows=%d -> %s", link_id, len(migrated), migrated)
        return {
            "link": link_id,
            "up": False,
            "migrated_count": len(migrated),
            "migrated": migrated,
        }

    def set_link_up(self, link_id: str) -> dict[str, Any]:
        """模拟线路恢复。

        注意：这里**不**把流迁回。已分配流继续走当前线路；只有 active 线路本身
        仍处于 down（例如两条线路曾同时断开）的卡死流，才立即改走刚恢复的线路。
        正常的回切由 ``_rebalance_loop`` 在队列清空 + 空闲超时后完成。
        """
        link = self.links.get(link_id)
        if link is None:
            raise KeyError(link_id)
        link.up = True
        link.up_at = time.monotonic()

        unstuck: list[dict[str, Any]] = []
        for flow in self.flows.values():
            if self.links[flow.active_link].up:
                continue
            target = self._round_robin(self._failover_rr, self.available_links())
            if target is None:
                continue
            old = flow.active_link
            flow.active_link = target
            flow.migrations += 1
            self.stats.flows_migrated += 1
            unstuck.append({"flow": flow.key, "from": old, "to": target, "backlog": flow.backlog})
        log.info("link %s UP; unstuck flows=%s", link_id, unstuck)
        return {
            "link": link_id,
            "up": True,
            "unstuck_count": len(unstuck),
            "unstuck": unstuck,
        }

    # ------------------------------------------------------------------ #
    # 入站与流管理
    # ------------------------------------------------------------------ #

    def ingest(self, data: bytes, addr: tuple[str, int]) -> None:
        """处理一个入站数据报（UDP 回调或测试直接调用）。"""
        now = time.monotonic()
        key = f"{addr[0]}:{addr[1]}"
        flow = self.flows.get(key)
        if flow is None:
            home = self._round_robin(self._new_flow_rr, self.available_links())
            if home is None:
                # 启动时两条线路都被模拟断开的极端情况：先挂到第一条，worker 会等待
                home = self.link_order[0]
            flow = FlowState(
                key=key,
                source=addr,
                home_link=home,
                active_link=home,
                queue=asyncio.Queue(maxsize=self.settings.flow_queue_max),
            )
            flow.worker = asyncio.create_task(self._flow_worker(flow), name=f"flow-{key}")
            self.flows[key] = flow
            self.stats.flows_created += 1
            log.info("new flow %s (source=%s) selected home link %s", key, addr, home)

        flow_seq = flow.enqueue_seq
        flow.enqueue_seq += 1
        pkt = Packet(
            data=data,
            source=addr,
            flow_seq=flow_seq,
            global_seq=next(self._global_seq),
            enqueued_at=now,
        )
        try:
            flow.queue.put_nowait(pkt)
        except asyncio.QueueFull:
            self.stats.dropped_queue_full += 1
            log.error("flow %s queue full (%d), packet flow_seq=%d dropped",
                       key, self.settings.flow_queue_max, flow_seq)
            return

        flow.backlog += 1
        flow.ingested += 1
        flow.last_enqueue_at = now
        flow.idle_since = None
        self.stats.ingested += 1

    def reset_runtime(self) -> None:
        """清空所有流/轨迹/计数并把线路与闸门复位（测试与演示用）。"""
        for flow in list(self.flows.values()):
            if flow.worker is not None:
                flow.worker.cancel()
        self.flows.clear()
        self.trace.clear()
        self.stats = ForwarderStats()
        self._new_flow_rr = itertools.count()
        self._failover_rr = itertools.count()
        self._global_seq = itertools.count()
        self._trace_seq = itertools.count()
        for link in self.links.values():
            link.up = True
            link.sent = 0
            link.send_errors = 0
            link.down_at = None
            link.up_at = None
        self.gate.set()
        log.info("forwarder runtime reset")

    # ------------------------------------------------------------------ #
    # 每流 worker：FIFO + 闸门 + 发送
    # ------------------------------------------------------------------ #

    def _resolve_send_link(self, flow: FlowState) -> str | None:
        """返回本报文应使用的线路；active 线路已断时惰性改选一条可用线路。"""
        if self.links[flow.active_link].up:
            return flow.active_link
        target = self._round_robin(self._failover_rr, self.available_links())
        if target is not None and target != flow.active_link:
            old = flow.active_link
            flow.active_link = target
            flow.migrations += 1
            self.stats.flows_migrated += 1
            log.warning("flow %s lazy failover %s -> %s", flow.key, old, target)
        return target

    async def _flow_worker(self, flow: FlowState) -> None:
        try:
            while True:
                pkt = await flow.queue.get()
                try:
                    # 暂停时在此挂起；报文已离开队列但仍计入 flow.backlog，
                    # 因此“队列清空”判定不会漏掉这个在制报文。
                    await self.gate.wait()

                    link_id = self._resolve_send_link(flow)
                    while link_id is None:
                        # 所有线路均断开：报文保留在本 worker，等待恢复，不丢不重。
                        await asyncio.sleep(0.05)
                        link_id = self._resolve_send_link(flow)
                    self._send_one(flow, pkt, link_id)
                except asyncio.CancelledError:
                    raise
                except Exception:  # noqa: BLE001 - 单流 worker 不能因一个报文退出
                    log.exception("flow worker error for %s", flow.key)
                finally:
                    flow.queue.task_done()
        except asyncio.CancelledError:
            log.debug("flow worker cancelled: %s", flow.key)
            raise

    def _send_one(self, flow: FlowState, pkt: Packet, link_id: str) -> None:
        link = self.links[link_id]
        ok = True
        error: str | None = None
        try:
            self.sender.send(link_id, link.endpoint.host, link.endpoint.udp_port, pkt.data)
        except OSError as exc:  # 本地发送失败（路由/套接字错误）
            ok = False
            error = f"{type(exc).__name__}: {exc}"
            link.send_errors += 1
            flow.send_errors += 1
            self.stats.send_errors += 1
            log.error("send failed flow=%s seq=%d link=%s: %s",
                      flow.key, pkt.flow_seq, link_id, error)
        else:
            link.sent += 1
            flow.sent += 1
            flow.last_sent_at = time.monotonic()
            flow.last_link = link_id
            self.stats.sent += 1
            # 仅在“成功交给生产 UDP 套接字”之后才复制镜像；镜像开销恒定且
            # 采样器内部从不抛异常，绝不影响生产转发。
            try:
                self.sampler.forwarded(
                    flow.key,
                    pkt.flow_seq,
                    pkt.data,
                    {
                        "link": link_id,
                        "host": link.endpoint.host,
                        "udp_port": link.endpoint.udp_port,
                    },
                )
            except Exception:  # noqa: BLE001 - 采样旁路失败不得影响生产
                log.exception("sampler.forwarded failed for flow=%s seq=%d",
                              flow.key, pkt.flow_seq)

        flow.backlog = max(0, flow.backlog - 1)
        if flow.backlog == 0:
            flow.idle_since = time.monotonic()

        self.trace.append({
            "idx": next(self._trace_seq),
            "ts": time.time(),
            "enqueued_mono": pkt.enqueued_at,
            "sent_mono": time.monotonic(),
            "flow_key": flow.key,
            "flow_seq": pkt.flow_seq,
            "global_seq": pkt.global_seq,
            "link": link_id,
            "bytes": len(pkt.data),
            "ok": ok,
            "error": error,
            "source": f"{pkt.source[0]}:{pkt.source[1]}",
        })

    # ------------------------------------------------------------------ #
    # 恢复后的空闲回切巡检
    # ------------------------------------------------------------------ #

    async def _rebalance_loop(self) -> None:
        interval = max(0.02, self.settings.rebalance_interval)
        while True:
            await asyncio.sleep(interval)
            try:
                now = time.monotonic()
                for flow in list(self.flows.values()):
                    if flow.backlog != 0:
                        continue                       # 队列/在制报文未清空
                    if flow.idle_since is None:
                        continue
                    idle_for = now - flow.idle_since
                    if idle_for < self.settings.idle_timeout:
                        continue                       # 空闲超时未到
                    if flow.active_link == flow.home_link:
                        continue                       # 已在归属线路
                    home = self.links.get(flow.home_link)
                    if home is None or not home.up:
                        continue                       # 归属线路尚未恢复
                    old = flow.active_link
                    flow.active_link = flow.home_link
                    flow.migrations += 1
                    self.stats.flows_rerouted += 1
                    log.info(
                        "idle re-route flow %s: %s -> home %s (drained and idle %.2fs)",
                        flow.key, old, flow.home_link, idle_for,
                    )
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                log.exception("rebalance loop error")

    # ------------------------------------------------------------------ #
    # 状态序列化（供 API）
    # ------------------------------------------------------------------ #

    def flow_dict(self, flow: FlowState) -> dict[str, Any]:
        now = time.monotonic()
        idle_for = None if flow.idle_since is None else round(now - flow.idle_since, 3)
        return {
            "key": flow.key,
            "source": {"ip": flow.source[0], "port": flow.source[1]},
            "home_link": flow.home_link,
            "active_link": flow.active_link,
            "queue_size": flow.queue.qsize(),
            "backlog": flow.backlog,
            "ingested": flow.ingested,
            "sent": flow.sent,
            "send_errors": flow.send_errors,
            "migrations": flow.migrations,
            "created_ago": round(now - flow.created_at, 3),
            "idle_for": idle_for,
            "last_link": flow.last_link,
            "last_sent_ago": None if flow.last_sent_at is None else round(now - flow.last_sent_at, 3),
        }

    def link_dict(self, link: LinkState) -> dict[str, Any]:
        now = time.monotonic()
        return {
            "id": link.endpoint.id,
            "up": link.up,
            "udp_host": link.endpoint.host,
            "udp_port": link.endpoint.udp_port,
            "receiver_http_url": link.endpoint.http_url,
            "sent": link.sent,
            "send_errors": link.send_errors,
            "down_for": None if link.down_at is None or link.up else round(now - link.down_at, 3),
            "up_for": None if link.up_at is None else round(now - link.up_at, 3),
        }

    def status_dict(self) -> dict[str, Any]:
        return {
            "paused": self.paused,
            "gate": "paused" if self.paused else "open",
            "ingest": {"host": self.settings.ingest_host, "port": self.settings.ingest_port, "proto": "udp"},
            "idle_timeout": self.settings.idle_timeout,
            "rebalance_interval": self.settings.rebalance_interval,
            "links": [self.link_dict(self.links[lid]) for lid in self.link_order],
            "flow_count": len(self.flows),
            "stats": {
                "ingested": self.stats.ingested,
                "sent": self.stats.sent,
                "send_errors": self.stats.send_errors,
                "dropped_queue_full": self.stats.dropped_queue_full,
                "flows_created": self.stats.flows_created,
                "flows_migrated": self.stats.flows_migrated,
                "flows_rerouted": self.stats.flows_rerouted,
            },
            "sampling": self.sampler.summary(),
        }
