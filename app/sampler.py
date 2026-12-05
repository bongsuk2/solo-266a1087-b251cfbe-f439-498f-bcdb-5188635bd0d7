"""旁路采样器：把某条流**成功交给生产 UDP 套接字**的报文镜像到独立诊断接收端。

需求语义逐条落实：

1. **按来源地址 + 端口选流**：采样会话绑定转发器的 flow key（``ip:port``）。
2. **同一时间只采一条**：已有活动会话时再次启动直接拒绝。
3. **只镜像成功发送的报文**：转发器仅在 ``_send_one()`` 发送成功分支调用
   ``Sampler.forwarded()``；发送失败或仍积压在队列里的报文不会进入镜像。
4. **保留原始字节 / 流内序号 / 实际出口**：镜像信封带 ``raw_b64``（可逐字节
   还原）、``flow_seq``（流内单调序号）、``egress``（本次真实发送的线路与目标）。
5. **诊断端卡住不影响生产**：镜像走独立 UDP socket + 独立 worker；生产 worker
   只做一次入队/预算检查，从不等待镜像发送或确认。镜像发送失败只影响采样。
6. **字节预算**：启动采样时给定 ``max_bytes``；**排队中**与**已发送待确认**的
   镜像副本共同占用预算，确认后释放；空间不足时舍弃副本并记录缺失序号。
7. **采样中可查**：已确认样本（含原始字节）和因空间不足缺失的 ``flow_seq``。
8. **停采即冻结**：``stop_session()`` 同步生成不可变报告；尚未确认的序号列为
   ``missing(unconfirmed)``。迟到 ACK 只记日志，不改变报告；新会话使用新
   ``session_id``，旧 ACK 也被拒绝，不会计入下一次采样。
"""

from __future__ import annotations

import asyncio
import base64
import itertools
import json
import logging
import socket
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Callable, Protocol

log = logging.getLogger("gsb.sampler")


# --------------------------------------------------------------------------- #
# 异常
# --------------------------------------------------------------------------- #

class SamplingError(Exception):
    """采样相关错误基类。"""


class AlreadySamplingError(SamplingError):
    """已有采样会话正在运行（同一时间只允许一条）。"""


class NoActiveSamplingError(SamplingError):
    """当前没有活动采样会话。"""


class SamplingStartError(SamplingError):
    """采样无法启动（如 ACK 监听端口绑定失败）。"""


# --------------------------------------------------------------------------- #
# 镜像发送抽象
# --------------------------------------------------------------------------- #

class MirrorSender(Protocol):
    """把镜像信封发往独立诊断接收端；非阻塞，失败不得影响生产转发。"""

    def send(self, data: bytes) -> None: ...

    def close(self) -> None: ...


class FakeMirrorSender:
    """测试用镜像发送器：记录信封，可模拟发送失败。"""

    def __init__(self) -> None:
        self.sent: list[bytes] = []
        self.fail = False
        self.closed = False

    def send(self, data: bytes) -> None:
        if self.fail:
            raise OSError("fake mirror send failure")
        self.sent.append(data)

    def close(self) -> None:
        self.closed = True


class _AckProtocol(asyncio.DatagramProtocol):
    """接收诊断端回发的 ACK（``{"type":"ack","session":...,"tokens":[...]}``）。"""

    def __init__(self, on_ack: Callable[[bytes, tuple[str, int]], None]) -> None:
        self._on_ack = on_ack

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        try:
            self._on_ack(data, addr)
        except Exception:  # noqa: BLE001 - ACK 回调绝不能击穿协议
            log.exception("sampler ACK handling failed from %s", addr)

    def error_received(self, exc: Exception) -> None:  # pragma: no cover
        log.debug("sampler ACK socket error: %r", exc)


class UdpMirrorSender:
    """独立 UDP socket：发送镜像并接收 ACK；目标地址惰性解析并缓存。

    socket 在首次采样时绑定，采样结束后仍保留到进程退出，以便接收迟到 ACK
    （迟到 ACK 会被会话 id 校验丢弃，不会改变任何报告）。
    """

    def __init__(self, host: str, port: int, ack_bind_host: str, ack_bind_port: int,
                 on_ack: Callable[[bytes, tuple[str, int]], None]) -> None:
        self._host = host
        self._port = port
        self._bind_host = ack_bind_host
        self._bind_port = ack_bind_port
        self._on_ack = on_ack
        self._transport: asyncio.DatagramTransport | None = None
        self._target: tuple[str, int] | None = None

    async def start(self) -> None:
        if self._transport is not None:
            return
        loop = asyncio.get_running_loop()
        try:
            transport, _ = await loop.create_datagram_endpoint(
                lambda: _AckProtocol(self._on_ack),
                local_addr=(self._bind_host, self._bind_port),
            )
        except OSError as exc:
            raise SamplingStartError(
                f"cannot bind diagnostic ACK socket {self._bind_host}:{self._bind_port}: {exc}"
            ) from exc
        self._transport = transport
        log.info("sampler mirror socket bound %s:%s -> %s:%s",
                 self._bind_host, self._bind_port, self._host, self._port)

    def _resolve(self) -> tuple[str, int]:
        if self._target is None:
            infos = socket.getaddrinfo(self._host, self._port, family=socket.AF_INET,
                                       type=socket.SOCK_DGRAM)
            addr = infos[0][4]
            self._target = (addr[0], addr[1])
        return self._target

    def send(self, data: bytes) -> None:
        if self._transport is None:
            raise SamplingStartError("mirror socket not started")
        self._transport.sendto(data, self._resolve())

    def close(self) -> None:
        if self._transport is not None:
            self._transport.close()
            self._transport = None


# --------------------------------------------------------------------------- #
# 会话数据结构
# --------------------------------------------------------------------------- #

@dataclass
class MirrorCopy:
    """一份待发送/待确认的镜像副本（raw 原始字节按需求保留）。"""

    token: int
    flow_seq: int
    data: bytes
    egress: dict[str, Any]
    mirror_size: int                 # 计入预算的字节数（原始载荷长度）
    forwarded_at: float


@dataclass
class SamplingSession:
    session_id: str
    flow_key: str
    source_ip: str
    source_port: int
    max_bytes: int
    diag_target: dict[str, Any]
    started_at: float                # wall clock
    started_mono: float = field(default_factory=time.monotonic)

    # 状态
    active: bool = True
    stopped_at: float | None = None
    stopped_mono: float | None = None

    # 预算：pending + inflight 共同占用
    used_bytes: int = 0
    peak_used_bytes: int = 0
    pending: deque[MirrorCopy] = field(default_factory=deque)
    inflight: dict[int, MirrorCopy] = field(default_factory=dict)
    confirmed: list[dict[str, Any]] = field(default_factory=list)

    # 缺失
    missing_space: list[int] = field(default_factory=list)
    missing_mirror_error: list[int] = field(default_factory=list)

    # 计数
    candidates: int = 0              # 采样窗口内成功转发的报文数
    enqueued: int = 0
    confirmed_count: int = 0
    acked_total: int = 0
    unknown_acks_ignored: int = 0
    mirror_send_errors: int = 0

    # 运行时
    token_counter: itertools.count = field(default_factory=itertools.count)
    wakeup: asyncio.Event = field(default_factory=asyncio.Event)
    worker: asyncio.Task[None] | None = None


class Sampler:
    """旁路采样控制器；所有方法都在同一 asyncio 事件循环线程内调用。"""

    def __init__(self, settings: Any, mirror_sender: MirrorSender | None = None) -> None:
        self.settings = settings
        self._mirror = mirror_sender
        self._owns_mirror = mirror_sender is None
        self.session: SamplingSession | None = None
        self.last_report: dict[str, Any] | None = None
        self.late_acks_ignored_total = 0
        self.foreign_acks_ignored_total = 0
        self._closed = False

    # ------------------------------------------------------------------ #
    # 生命周期
    # ------------------------------------------------------------------ #

    def _ensure_mirror(self) -> MirrorSender:
        if self._mirror is None:
            self._mirror = UdpMirrorSender(
                host=self.settings.diag_host,
                port=self.settings.diag_udp_port,
                ack_bind_host=self.settings.diag_ack_bind_host,
                ack_bind_port=self.settings.diag_ack_bind_port,
                on_ack=self.handle_ack,
            )
        return self._mirror

    async def start_session(self, source_ip: str, source_port: int, max_bytes: int) -> dict[str, Any]:
        if max_bytes <= 0:
            raise SamplingStartError("max_bytes must be > 0")
        if self.session is not None and self.session.active:
            raise AlreadySamplingError(
                f"sampling already active for {self.session.flow_key} "
                f"(session {self.session.session_id})"
            )
        sender = self._ensure_mirror()
        if isinstance(sender, UdpMirrorSender):
            await sender.start()

        flow_key = f"{source_ip}:{source_port}"
        session = SamplingSession(
            session_id=f"s{int(time.time() * 1000)}-{next(_SESSION_IDS)}",
            flow_key=flow_key,
            source_ip=source_ip,
            source_port=source_port,
            max_bytes=max_bytes,
            diag_target={
                "host": self.settings.diag_host,
                "udp_port": self.settings.diag_udp_port,
                "http_url": self.settings.diag_http_url,
            },
            started_at=time.time(),
        )
        session.worker = asyncio.create_task(self._mirror_worker(session),
                                             name=f"sampler-{session.session_id}")
        self.session = session
        self.last_report = None
        log.info("sampling START session=%s flow=%s max_bytes=%d diag=%s:%s",
                 session.session_id, flow_key, max_bytes,
                 self.settings.diag_host, self.settings.diag_udp_port)
        return self._status_dict(session)

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        session = self.session
        if session is not None and session.active:
            self._finalize(session)
        if session is not None and session.worker is not None:
            try:
                await session.worker
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
        if self._owns_mirror and self._mirror is not None:
            self._mirror.close()
        self._mirror = None

    def summary(self) -> dict[str, Any]:
        """紧凑摘要，供 /api/status 使用（不嵌入完整确认样本列表）。"""
        session = self.session
        if session is not None and session.active:
            return {
                "active": True,
                "session_id": session.session_id,
                "flow_key": session.flow_key,
                "max_bytes": session.max_bytes,
                "candidates": session.candidates,
                "confirmed_count": len(session.confirmed),
                "used_bytes": session.used_bytes,
                "missing_space": len(set(session.missing_space)),
                "missing_mirror_error": len(set(session.missing_mirror_error)),
            }
        report = self.last_report
        if report is not None:
            return {
                "active": False,
                "frozen": True,
                "session_id": report["session_id"],
                "flow_key": report["flow_key"],
                "max_bytes": report["max_bytes"],
                "candidates": report["candidates"],
                "confirmed_count": report["confirmed_count"],
                "missing_count": report["missing_count"],
            }
        return {"active": False, "frozen": False}

    # ------------------------------------------------------------------ #
    # 生产侧接入口（必须 O(1) 且绝不抛异常影响转发）
    # ------------------------------------------------------------------ #

    def forwarded(self, flow_key: str, flow_seq: int, data: bytes,
                  egress: dict[str, Any]) -> None:
        """转发器成功把报文交给生产 UDP 套接字后调用。

        只有与采样会话同一 flow key 的报文才会被复制；预算不足时直接丢弃副本
        并记录 ``missing_space``，从不阻塞生产 worker。
        """
        session = self.session
        if session is None or not session.active or flow_key != session.flow_key:
            return
        session.candidates += 1
        size = len(data)
        if size == 0:
            size = 1  # 空载荷也视为占用 1 字节，避免无界复制
        if session.used_bytes + size > session.max_bytes:
            session.missing_space.append(flow_seq)
            log.warning("sampling session=%s space exhausted (used=%d/%d); drop seq=%s",
                        session.session_id, session.used_bytes, session.max_bytes, flow_seq)
            return

        token = next(session.token_counter)
        copy = MirrorCopy(
            token=token,
            flow_seq=flow_seq,
            data=data,
            egress=dict(egress),
            mirror_size=size,
            forwarded_at=time.time(),
        )
        session.used_bytes += size
        if session.used_bytes > session.peak_used_bytes:
            session.peak_used_bytes = session.used_bytes
        session.pending.append(copy)
        session.enqueued += 1
        session.wakeup.set()

    # ------------------------------------------------------------------ #
    # 镜像 worker（独立任务；诊断端卡住只堆积采样侧内存）
    # ------------------------------------------------------------------ #

    async def _mirror_worker(self, session: SamplingSession) -> None:
        try:
            while not self._closed:
                await session.wakeup.wait()
                session.wakeup.clear()
                processed = 0
                while session.pending and session.active:
                    if processed:
                        # 让出事件循环：避免大积压时一次性独占循环，也让 stop/cancel
                        # 能在批次之间生效。
                        await asyncio.sleep(0)
                    processed += 1
                    copy = session.pending.popleft()
                    envelope = self._envelope(session, copy)
                    try:
                        assert self._mirror is not None
                        self._mirror.send(envelope)
                    except Exception as exc:  # noqa: BLE001
                        # 镜像发送失败：释放预算、记录缺失；生产不受影响
                        session.mirror_send_errors += 1
                        session.used_bytes = max(0, session.used_bytes - copy.mirror_size)
                        session.missing_mirror_error.append(copy.flow_seq)
                        log.warning("sampling session=%s mirror send failed seq=%s: %r",
                                    session.session_id, copy.flow_seq, exc)
                        continue
                    # 已交给诊断端，等待 ACK；仍在预算内
                    session.inflight[copy.token] = copy
        except asyncio.CancelledError:
            log.debug("sampler worker cancelled session=%s", session.session_id)
            raise

    def _envelope(self, session: SamplingSession, copy: MirrorCopy) -> bytes:
        return json.dumps({
            "type": "mirror",
            "session": session.session_id,
            "token": copy.token,
            "flow_key": session.flow_key,
            "flow_seq": copy.flow_seq,
            "source": {"ip": session.source_ip, "port": session.source_port},
            "egress": copy.egress,
            "bytes": len(copy.data),
            "forwarded_at": copy.forwarded_at,
            "raw_b64": base64.b64encode(copy.data).decode("ascii"),
        }, separators=(",", ":")).encode("utf-8")

    # ------------------------------------------------------------------ #
    # ACK
    # ------------------------------------------------------------------ #

    def handle_ack(self, data: bytes, addr: tuple[str, int]) -> None:
        """处理诊断端 ACK 数据报。

        会话 id 不匹配（上一会话的迟到 ACK）或会话已停：只记日志，不改变任何
        状态或报告。当前会话内未知 token 同样忽略。
        """
        try:
            obj = json.loads(data.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            log.debug("sampler ignores malformed ACK from %s", addr)
            return
        if not isinstance(obj, dict) or obj.get("type") != "ack":
            log.debug("sampler ignores non-ack datagram from %s", addr)
            return
        session = self.session
        sid = obj.get("session")
        if session is None or sid != session.session_id or not session.active:
            # 迟到/外来 ACK：只记录在采样器级计数器上，绝不写入任何会话状态，
            # 因此既不会改变已冻结报告，也不会被下一次采样计入。
            if session is None:
                self.foreign_acks_ignored_total += 1
            else:
                self.late_acks_ignored_total += 1
            log.info("sampler ignores late/foreign ACK session=%r from %s", sid, addr)
            return
        tokens = obj.get("tokens")
        if not isinstance(tokens, list):
            tokens = [obj.get("token")]
        for token in tokens:
            try:
                token_i = int(token)
            except (TypeError, ValueError):
                continue
            copy = session.inflight.pop(token_i, None)
            if copy is None:
                session.unknown_acks_ignored += 1
                continue
            session.used_bytes = max(0, session.used_bytes - copy.mirror_size)
            session.acked_total += 1
            session.confirmed_count += 1
            session.confirmed.append({
                "token": copy.token,
                "flow_seq": copy.flow_seq,
                "bytes": len(copy.data),
                "egress": copy.egress,
                "forwarded_at": copy.forwarded_at,
                "confirmed_at": time.time(),
                "raw_b64": base64.b64encode(copy.data).decode("ascii"),
            })

    # ------------------------------------------------------------------ #
    # 停止 / 冻结报告
    # ------------------------------------------------------------------ #

    def stop_session(self) -> dict[str, Any]:
        """立即冻结并返回报告；尚未确认的序号一律列为 ``missing(unconfirmed)``。"""
        session = self.session
        if session is None or not session.active:
            raise NoActiveSamplingError("no active sampling session")
        return self._finalize(session)

    def _finalize(self, session: SamplingSession) -> dict[str, Any]:
        # 同步标记停采：自此 forwarded()/ACK 都不再接受该会话的新副本。
        session.active = False
        session.stopped_at = time.time()
        session.stopped_mono = time.monotonic()
        if session.worker is not None:
            session.worker.cancel()

        # 停采瞬间仍在排队（尚未发出）的副本与已发出未确认的副本
        unconfirmed_seqs = {c.flow_seq for c in session.pending}
        unconfirmed_seqs.update(c.flow_seq for c in session.inflight.values())
        space_seqs = set(session.missing_space)
        error_seqs = set(session.missing_mirror_error)
        confirmed_seqs = {s["flow_seq"] for s in session.confirmed}

        report = {
            "session_id": session.session_id,
            "flow_key": session.flow_key,
            "source": {"ip": session.source_ip, "port": session.source_port},
            "diag_target": session.diag_target,
            "max_bytes": session.max_bytes,
            "started_at": session.started_at,
            "stopped_at": session.stopped_at,
            "duration_s": round(session.stopped_mono - session.started_mono, 3),
            "active": False,
            "frozen": True,
            "candidates": session.candidates,
            "confirmed_count": len(session.confirmed),
            "missing_count": len(space_seqs) + len(unconfirmed_seqs) + len(error_seqs),
            "missing": {
                "space": sorted(space_seqs),
                "unconfirmed": sorted(unconfirmed_seqs),
                "mirror_error": sorted(error_seqs),
            },
            "confirmed": sorted(session.confirmed, key=lambda c: (c["flow_seq"], c["token"])),
            "confirmed_seqs": sorted(confirmed_seqs),
            "peak_used_bytes": session.peak_used_bytes,
            "used_bytes_at_stop": session.used_bytes,
            "counters": {
                "enqueued": session.enqueued,
                "acked_total": session.acked_total,
                "unknown_acks_ignored": session.unknown_acks_ignored,
                "mirror_send_errors": session.mirror_send_errors,
            },
        }
        self.last_report = report
        log.info("sampling STOP session=%s candidates=%d confirmed=%d missing=%d",
                 session.session_id, session.candidates, len(session.confirmed),
                 report["missing_count"])
        return report

    # ------------------------------------------------------------------ #
    # 查询（采样中 / 已停报告 / 最后报告）
    # ------------------------------------------------------------------ #

    def _status_dict(self, session: SamplingSession) -> dict[str, Any]:
        now = time.monotonic()
        space_seqs = set(session.missing_space)
        error_seqs = set(session.missing_mirror_error)
        return {
            "session_id": session.session_id,
            "flow_key": session.flow_key,
            "source": {"ip": session.source_ip, "port": session.source_port},
            "diag_target": session.diag_target,
            "max_bytes": session.max_bytes,
            "started_at": session.started_at,
            "duration_s": round(now - session.started_mono, 3),
            "active": session.active,
            "candidates": session.candidates,
            "confirmed_count": len(session.confirmed),
            "missing_count": len(space_seqs) + len(error_seqs),
            "missing": {
                "space": sorted(space_seqs),
                "mirror_error": sorted(error_seqs),
            },
            "budget": {
                "max_bytes": session.max_bytes,
                "used_bytes": session.used_bytes,          # 排队 + 未确认
                "remaining_bytes": max(0, session.max_bytes - session.used_bytes),
                "pending": len(session.pending),
                "inflight": len(session.inflight),
                "peak_used_bytes": session.peak_used_bytes,
            },
            "counters": {
                "enqueued": session.enqueued,
                "acked_total": session.acked_total,
                "unknown_acks_ignored": session.unknown_acks_ignored,
                "mirror_send_errors": session.mirror_send_errors,
            },
            "confirmed": sorted(session.confirmed, key=lambda c: (c["flow_seq"], c["token"])),
        }

    def status(self) -> dict[str, Any]:
        session = self.session
        if session is not None and session.active:
            result = self._status_dict(session)
            result["late_acks_ignored_total"] = self.late_acks_ignored_total
            result["foreign_acks_ignored_total"] = self.foreign_acks_ignored_total
            return result
        if self.last_report is not None:
            return {
                "active": False,
                "frozen": True,
                "last_report": self.last_report,
                "late_acks_ignored_total": self.late_acks_ignored_total,
                "foreign_acks_ignored_total": self.foreign_acks_ignored_total,
            }
        return {
            "active": False,
            "frozen": False,
            "last_report": None,
            "late_acks_ignored_total": self.late_acks_ignored_total,
            "foreign_acks_ignored_total": self.foreign_acks_ignored_total,
        }

    def samples(self) -> dict[str, Any]:
        """已确认样本：采样中实时返回当前会话，停采后返回冻结报告。"""
        session = self.session
        if session is not None and session.active:
            return {
                "active": True,
                "session_id": session.session_id,
                "flow_key": session.flow_key,
                "confirmed_count": len(session.confirmed),
                "confirmed": sorted(session.confirmed, key=lambda c: (c["flow_seq"], c["token"])),
                "missing_space": sorted(set(session.missing_space)),
                "missing_mirror_error": sorted(set(session.missing_mirror_error)),
            }
        if self.last_report is not None:
            return {
                "active": False,
                "frozen": True,
                "session_id": self.last_report["session_id"],
                "flow_key": self.last_report["flow_key"],
                "confirmed_count": self.last_report["confirmed_count"],
                "confirmed": self.last_report["confirmed"],
                "missing_space": self.last_report["missing"]["space"],
                "missing_unconfirmed": self.last_report["missing"]["unconfirmed"],
                "missing_mirror_error": self.last_report["missing"]["mirror_error"],
            }
        return {"active": False, "frozen": False, "confirmed_count": 0, "confirmed": [],
                "missing_space": [], "missing_unconfirmed": [], "missing_mirror_error": []}


_SESSION_IDS = itertools.count(1)
