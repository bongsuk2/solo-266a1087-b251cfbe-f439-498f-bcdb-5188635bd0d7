"""单路上联的 UDP 接收端（模拟厂区两路 UDP 接收端之一）。

每个 uplink 容器运行一个本应用实例：

- 监听 ``RECEIVER_UDP_PORT``（默认 9001 / 9002）UDP，逐包记录**实际到达顺序**；
- 同时在 uvicorn HTTP 端口（Compose 中 8081 / 8082）提供：
  - ``GET  /health``     健康与计数
  - ``GET  /received``   实收顺序（按到达索引升序），即需求要求的“实收顺序”
  - ``POST /reset``       清空记录（测试/演示各阶段之间使用）

载荷约定：设备/客户端可发送 JSON 对象 ``{"flow": "...", "seq": 1, "label": "..."}``，
接收端会解析出 flow/seq/label 便于核对；非 JSON 报文按原始文本记录。
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("gsb.receiver")

LINK_ID = os.environ.get("RECEIVER_LINK", "A")
UDP_PORT = int(os.environ.get("RECEIVER_UDP_PORT", "9001"))
MAX_RECORDS = int(os.environ.get("RECEIVER_MAX_RECORDS", "200000"))


class ReceiverState:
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


state = ReceiverState()


class RecordingProtocol(asyncio.DatagramProtocol):
    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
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
    log.info("receiver link=%s listening udp/0.0.0.0:%d (http on uvicorn port)", LINK_ID, UDP_PORT)
    try:
        yield
    finally:
        transport.close()
        state.transport = None


app = FastAPI(
    title=f"GSB uplink-{LINK_ID} UDP receiver",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health")
async def health() -> dict[str, Any]:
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
    state.reset()
    log.info("link %s records reset", LINK_ID)
    return {"ok": True, "link": LINK_ID, "count": 0}
