"""单路 UDP 接收端；同一份代码也承载“独立诊断接收端”。

两种角色由环境变量 ``RECEIVER_MODE`` 选择：

- ``uplink``（默认）：厂区两路上联的普通接收端（``uplink-a`` / ``uplink-b``）。
  监听 ``RECEIVER_UDP_PORT``，逐包记录**实际到达顺序**；HTTP 提供
  ``GET /health``、``GET /received``、``POST /reset``。

- ``diag``：旁路采样的**独立诊断接收端**。接收转发器发来的镜像信封
  （``{"type":"mirror", ...}``，含原始字节 ``raw_b64``、流内序号 ``flow_seq``、
  实际出口 ``egress``），记录样本并**逐包回发 ACK** 到数据报来源地址。
  诊断端可被“卡住”（``POST /diag/pause``）：暂停时收到的镜像只进入有界积压、
  不回 ACK，用于演示“诊断端卡住时生产转发照常”；``POST /diag/resume`` 后
  按到达顺序处理积压并回 ACK（此时这些 ACK 对已停止的采样会话即为迟到 ACK）。

载荷约定（uplink 模式）：设备可发 JSON ``{"flow": "...", "seq": 1, "label": "..."}``，
接收端解析出 flow/seq/label 便于核对；非 JSON 报文按原始文本记录。
"""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("gsb.receiver")

MODE = os.environ.get("RECEIVER_MODE", "uplink").lower()
LINK_ID = os.environ.get("RECEIVER_LINK", "A" if MODE != "diag" else "DIAG")
UDP_PORT = int(os.environ.get("RECEIVER_UDP_PORT", "9001" if MODE != "diag" else "9100"))
MAX_RECORDS = int(os.environ.get("RECEIVER_MAX_RECORDS", "200000"))
# diag 模式暂停时允许积压的镜像条数（有界，避免无界内存增长）
DIAG_BACKLOG_MAX = int(os.environ.get("DIAG_BACKLOG_MAX", "20000"))


class ReceiverState:
    """普通接收端状态。"""

    def __init__(self) -> None:
        self.records: list[dict[str, Any]] = []
        self.counter = 0
        self.started_at = time.time()
        self.transport: asyncio.DatagramTransport | None = None

    def add(self, data: bytes, addr: tuple[str, int]) -> dict[str, Any]:
        self.counter += 1
        flow = seq = label = None
        try:
            obj = json.loads(data.decode("utf-8"))
            if isinstance(obj, dict):
                flow = obj.get("flow")
                seq = obj.get("seq", obj.get("sequence"))
                label = obj.get("label")
        except (UnicodeDecodeError, json.JSONDecodeError):
            pass
        record = {
            "index": self.counter,
            "ts": round(time.time(), 6),
            "mono": round(time.monotonic(), 6),
            "source": f"{addr[0]}:{addr[1]}",
            "bytes": len(data),
            "raw": data.decode("utf-8", errors="replace"),
            "flow": flow,
            "seq": seq,
            "label": label,
        }
        self.records.append(record)
        if len(self.records) > MAX_RECORDS:
            # 丢弃最旧的记录（索引仍然单调）
            del self.records[: len(self.records) - MAX_RECORDS]
        return record

    def reset(self) -> None:
        self.records.clear()
        self.counter = 0


class DiagState:
    """诊断接收端状态：样本记录、ACK、暂停积压。"""

    def __init__(self) -> None:
        self.samples: list[dict[str, Any]] = []
        self.counter = 0
        self.paused = False
        self.backlog: list[tuple[bytes, tuple[str, int]]] = []
        self.acked = 0
        self.ack_errors = 0
        self.bad_envelopes = 0
        self.backlog_dropped = 0
        self.backlog_peak = 0
        self.started_at = time.time()
        self.transport: asyncio.DatagramTransport | None = None

    def handle(self, data: bytes, addr: tuple[str, int]) -> None:
        if self.paused:
            if len(self.backlog) >= DIAG_BACKLOG_MAX:
                # 诊断端卡死且积压满：丢弃最旧，模拟消费端来不及处理
                self.backlog.pop(0)
                self.backlog_dropped += 1
            self.backlog.append((data, addr))
            self.backlog_peak = max(self.backlog_peak, len(self.backlog))
            return
        self._process(data, addr)

    def _process(self, data: bytes, addr: tuple[str, int]) -> None:
        try:
            obj = json.loads(data.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            self.bad_envelopes += 1
            log.warning("diag got non-JSON datagram from %s (%d bytes)", addr, len(data))
            return
        if not isinstance(obj, dict) or obj.get("type") != "mirror":
            self.bad_envelopes += 1
            log.warning("diag got unexpected envelope from %s", addr)
            return

        session = obj.get("session")
        token = obj.get("token")
        raw_b64 = obj.get("raw_b64")
        try:
            raw_bytes = base64.b64decode(raw_b64) if isinstance(raw_b64, str) else b""
        except ValueError:
            raw_bytes = b""
            self.bad_envelopes += 1

        self.counter += 1
        record = {
            "index": self.counter,
            "session": session,
            "token": token,
            "flow_key": obj.get("flow_key"),
            "flow_seq": obj.get("flow_seq"),
            "source": obj.get("source"),
            "egress": obj.get("egress"),
            "bytes": obj.get("bytes"),
            "raw_bytes_b64": base64.b64encode(raw_bytes).decode("ascii"),
            "raw": raw_bytes.decode("utf-8", errors="replace"),
            "recv_at": round(time.time(), 6),
            "recv_mono": round(time.monotonic(), 6),
        }
        self.samples.append(record)
        if len(self.samples) > MAX_RECORDS:
            del self.samples[: len(self.samples) - MAX_RECORDS]

        self._send_ack(session, token, addr)

    def _send_ack(self, session: Any, token: Any, addr: tuple[str, int]) -> None:
        if self.transport is None or session is None or token is None:
            return
        ack = json.dumps({"type": "ack", "session": session, "tokens": [token]},
                         separators=(",", ":")).encode("utf-8")
        try:
            self.transport.sendto(ack, addr)
            self.acked += 1
        except OSError as exc:  # pragma: no cover
            self.ack_errors += 1
            log.warning("diag ACK send to %s failed: %r", addr, exc)

    def pause(self) -> None:
        self.paused = True
        log.info("diag receiver PAUSED (simulating stuck consumer; no ACKs)")

    def resume(self) -> int:
        self.paused = False
        drained = 0
        while self.backlog:
            data, addr = self.backlog.pop(0)
            self._process(data, addr)
            drained += 1
        log.info("diag receiver RESUMED; processed %d backlogged mirror(s)", drained)
        return drained

    def reset(self) -> None:
        self.samples.clear()
        self.counter = 0
        self.backlog.clear()
        self.acked = 0
        self.ack_errors = 0
        self.bad_envelopes = 0
        self.backlog_dropped = 0
        self.backlog_peak = 0

    def status(self) -> dict[str, Any]:
        return {
            "mode": "diag",
            "link": LINK_ID,
            "udp_port": UDP_PORT,
            "paused": self.paused,
            "ack_count": self.acked,
            "ack_errors": self.ack_errors,
            "bad_envelopes": self.bad_envelopes,
            "sample_count": self.counter,
            "backlog": len(self.backlog),
            "backlog_peak": self.backlog_peak,
            "backlog_dropped": self.backlog_dropped,
            "uptime_s": round(time.time() - self.started_at, 1),
        }


state = ReceiverState()
diag = DiagState()


class RecordingProtocol(asyncio.DatagramProtocol):
    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        if MODE == "diag":
            diag.handle(data, addr)
            return
        rec = state.add(data, addr)
        log.info("link %s recv #%d from %s bytes=%d label=%s",
                 LINK_ID, rec["index"], rec["source"], rec["bytes"], rec["label"])

    def error_received(self, exc: Exception) -> None:  # pragma: no cover
        log.warning("link %s UDP error: %r", LINK_ID, exc)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    loop = asyncio.get_running_loop()
    transport, _ = await loop.create_datagram_endpoint(
        RecordingProtocol, local_addr=("0.0.0.0", UDP_PORT)
    )
    state.transport = transport
    diag.transport = transport
    log.info("receiver mode=%s link=%s listening udp/0.0.0.0:%d (http on uvicorn port)",
             MODE, LINK_ID, UDP_PORT)
    try:
        yield
    finally:
        transport.close()
        state.transport = None
        diag.transport = None


app = FastAPI(
    title=f"GSB {'diag' if MODE == 'diag' else 'uplink-' + LINK_ID} UDP receiver",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health")
async def health() -> dict[str, Any]:
    if MODE == "diag":
        return {"ok": True, **diag.status()}
    return {
        "ok": True,
        "link": LINK_ID,
        "udp_port": UDP_PORT,
        "received_count": state.counter,
        "uptime_s": round(time.time() - state.started_at, 1),
    }


@app.get("/received")
async def received(limit: int | None = None) -> dict[str, Any]:
    """返回本路 UDP 接收端的实收顺序（按到达先后）。

    ``limit`` 可选，只返回最后 N 条；默认返回全部。
    """
    if MODE == "diag":
        # 诊断端同样暴露 /received，返回已处理样本的实收顺序（附加样本字段）
        return {
            "link": LINK_ID, "udp_port": UDP_PORT, "mode": "diag",
            "count": diag.counter, "returned": len(diag.samples),
            "order": diag.samples,
        }
    order = state.records if limit is None else state.records[-limit:]
    return {
        "link": LINK_ID,
        "udp_port": UDP_PORT,
        "count": state.counter,
        "returned": len(order),
        "order": order,
    }


@app.post("/reset")
async def reset() -> dict[str, Any]:
    if MODE == "diag":
        diag.reset()
        log.info("diag samples reset")
        return {"ok": True, "link": LINK_ID, "mode": "diag", "count": 0}
    state.reset()
    log.info("link %s records reset", LINK_ID)
    return {"ok": True, "link": LINK_ID, "count": 0}


# --------------------------------------------------------------------------- #
# 诊断端专用：样本查询与“卡住”模拟（仅 diag 模式）
# --------------------------------------------------------------------------- #

def _require_diag() -> None:
    if MODE != "diag":
        raise HTTPException(status_code=404, detail="not a diagnostic receiver")


@app.get("/samples")
async def samples(limit: int | None = None, session: str | None = None) -> dict[str, Any]:
    """诊断端已确认（已处理并已 ACK）的样本，按到达顺序。"""
    _require_diag()
    items = diag.samples
    if session is not None:
        items = [s for s in items if s.get("session") == session]
    if limit is not None:
        items = items[-limit:]
    return {"mode": "diag", "session": session, "count": diag.counter,
            "returned": len(items), "samples": items}


@app.get("/diag/status")
async def diag_status() -> dict[str, Any]:
    _require_diag()
    return diag.status()


@app.post("/diag/pause")
async def diag_pause() -> dict[str, Any]:
    """模拟诊断端卡住：接收但不处理、不回 ACK，积压有界。"""
    _require_diag()
    diag.pause()
    return {"ok": True, **diag.status()}


@app.post("/diag/resume")
async def diag_resume() -> dict[str, Any]:
    """恢复处理积压并按序回 ACK（对已停止的会话即为迟到 ACK）。"""
    _require_diag()
    drained = diag.resume()
    return {"ok": True, "drained": drained, **diag.status()}
