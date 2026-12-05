"""FastAPI 控制面：管理本地 UDP 转发器，并聚合两路 UDP 接收端的实收顺序。

运行（Compose 的 forwarder 服务，或本地裸进程）::

    uvicorn app.control:app --host 0.0.0.0 --port 8000
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
import urllib.error
import urllib.request
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

from .config import Settings
from .forwarder import Forwarder
from .sampler import AlreadySamplingError, NoActiveSamplingError, SamplingStartError

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("gsb.control")

settings = Settings.from_env()
forwarder = Forwarder(settings)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await forwarder.start()
    try:
        yield
    finally:
        await forwarder.stop()


app = FastAPI(
    title="GSB 双上联 UDP 转发器控制面",
    version="1.0.0",
    description=(
        "按来源地址+端口区分设备流；新流在可用线路间轮选；支持暂停/放行出包、"
        "模拟线路断开/恢复、查询流表与两路 UDP 接收端实收顺序。"
    ),
    lifespan=lifespan,
)


# --------------------------------------------------------------------------- #
# 请求模型
# --------------------------------------------------------------------------- #

class GateBody(BaseModel):
    paused: bool = Field(..., description="true=暂停出包（积包）；false=放行")


class SamplingStartBody(BaseModel):
    source_ip: str = Field(..., description="要采样的流来源 IPv4 地址")
    source_port: int = Field(..., ge=1, le=65535, description="要采样的流来源端口（与 IP 共同标识一条流）")
    max_bytes: int = Field(..., gt=0, description="本次采样的字节上限（排队+未确认镜像共同占用）")


# --------------------------------------------------------------------------- #
# 工具：调用接收端 HTTP
# --------------------------------------------------------------------------- #

def _http_json_sync(url: str, method: str = "GET", timeout: float = 3.0) -> dict[str, Any]:
    data = b"" if method == "POST" else None
    req = urllib.request.Request(url, data=data, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310 - 内部容器地址
        return json.loads(resp.read().decode("utf-8"))


async def _call_receiver(base_url: str, path: str, method: str = "GET") -> dict[str, Any]:
    return await asyncio.to_thread(_http_json_sync, base_url.rstrip("/") + path, method)


async def _gather_receiver(path: str, method: str = "GET") -> dict[str, Any]:
    """并发查询两路接收端，单路失败不影响另一路结果。"""
    results = await asyncio.gather(
        *[_call_receiver(ep.http_url, path, method) for ep in settings.links],
        return_exceptions=True,
    )
    links: dict[str, Any] = {}
    for ep, result in zip(settings.links, results):
        if isinstance(result, Exception):
            links[ep.id] = {
                "ok": False,
                "link": ep.id,
                "receiver_url": ep.http_url,
                "error": f"{type(result).__name__}: {result}",
                "order": [],
                "count": 0,
            }
        else:
            links[ep.id] = {"ok": True, "receiver_url": ep.http_url, **result}
    return {"generated_at": time.time(), "links": links}


# --------------------------------------------------------------------------- #
# 基础
# --------------------------------------------------------------------------- #

@app.get("/", tags=["meta"])
async def root() -> dict[str, Any]:
    return {
        "service": "gsb-dual-uplink-udp-forwarder",
        "version": app.version,
        "docs": "/docs",
        "endpoints": [
            "GET  /health",
            "GET  /api/status",
            "GET  /api/links",
            "POST /api/links/{link_id}/down",
            "POST /api/links/{link_id}/up",
            "POST /api/gate/pause",
            "POST /api/gate/resume",
            "POST /api/gate",
            "GET  /api/flows",
            "GET  /api/flows/{flow_key}",
            "GET  /api/trace",
            "GET  /api/received",
            "POST /api/receivers/reset",
            "POST /api/forward/reset",
            "POST /api/sampling/start",
            "POST /api/sampling/stop",
            "GET  /api/sampling",
            "GET  /api/sampling/samples",
            "GET  /api/sampling/report",
        ],
    }


@app.get("/health", tags=["meta"])
async def health() -> dict[str, Any]:
    return {"ok": True, "service": "gsb-control", "time": time.time(), "paused": forwarder.paused}


# --------------------------------------------------------------------------- #
# 状态 / 流表 / 轨迹
# --------------------------------------------------------------------------- #

@app.get("/api/status", tags=["forwarder"])
async def get_status() -> dict[str, Any]:
    return forwarder.status_dict()


@app.get("/api/links", tags=["links"])
async def get_links() -> dict[str, Any]:
    return {"links": [forwarder.link_dict(forwarder.links[lid]) for lid in forwarder.link_order]}


@app.get("/api/flows", tags=["flows"])
async def get_flows() -> dict[str, Any]:
    flows = [forwarder.flow_dict(f) for f in sorted(forwarder.flows.values(), key=lambda f: f.key)]
    return {"count": len(flows), "flows": flows}


@app.get("/api/flows/{flow_key:path}", tags=["flows"])
async def get_flow(flow_key: str) -> dict[str, Any]:
    flow = forwarder.flows.get(flow_key)
    if flow is None:
        raise HTTPException(status_code=404, detail=f"unknown flow: {flow_key}")
    return forwarder.flow_dict(flow)


@app.get("/api/trace", tags=["flows"])
async def get_trace(
    flow: str | None = Query(default=None, description="按流 key（ip:port）过滤"),
    limit: int = Query(default=500, ge=1, le=10000),
) -> dict[str, Any]:
    events = list(forwarder.trace)
    if flow is not None:
        events = [e for e in events if e["flow_key"] == flow]
    events = events[-limit:]
    return {"count": len(events), "events": events}


@app.post("/api/forward/reset", tags=["maintenance"])
async def reset_forwarder() -> dict[str, Any]:
    forwarder.reset_runtime()
    return {"ok": True, "status": forwarder.status_dict()}


# --------------------------------------------------------------------------- #
# 闸门：暂停 / 放行出包
# --------------------------------------------------------------------------- #

@app.post("/api/gate/pause", tags=["gate"])
async def gate_pause() -> dict[str, Any]:
    forwarder.pause()
    return {"ok": True, "paused": True, "message": "egress paused; packets accumulate in per-flow queues"}


@app.post("/api/gate/resume", tags=["gate"])
async def gate_resume() -> dict[str, Any]:
    forwarder.resume()
    return {"ok": True, "paused": False, "message": "egress resumed; queued packets drain FIFO per flow"}


@app.post("/api/gate", tags=["gate"])
async def gate_set(body: GateBody) -> dict[str, Any]:
    if body.paused:
        forwarder.pause()
    else:
        forwarder.resume()
    return {"ok": True, "paused": forwarder.paused}


# --------------------------------------------------------------------------- #
# 线路断开 / 恢复（模拟）
# --------------------------------------------------------------------------- #

@app.post("/api/links/{link_id}/down", tags=["links"])
async def link_down(link_id: str) -> dict[str, Any]:
    if link_id not in forwarder.links:
        raise HTTPException(status_code=404, detail=f"unknown link: {link_id} (want A/B)")
    result = forwarder.set_link_down(link_id)
    result["status"] = forwarder.status_dict()
    return result


@app.post("/api/links/{link_id}/up", tags=["links"])
async def link_up(link_id: str) -> dict[str, Any]:
    if link_id not in forwarder.links:
        raise HTTPException(status_code=404, detail=f"unknown link: {link_id} (want A/B)")
    result = forwarder.set_link_up(link_id)
    result["status"] = forwarder.status_dict()
    return result


# --------------------------------------------------------------------------- #
# 两路 UDP 接收端实收顺序（聚合）
# --------------------------------------------------------------------------- #

@app.get("/api/received", tags=["receivers"])
async def get_received() -> dict[str, Any]:
    """返回两路 UDP 接收端各自的实收顺序（按到达索引）。

    每个 link 节点包含 ``order``（报文记录数组，含 index/label/flow/seq/raw/source）
    与 ``count``；某路接收端不可达时该节点 ``ok=false`` 且带 error。
    """
    return await _gather_receiver("/received")


@app.post("/api/receivers/reset", tags=["receivers"])
async def reset_receivers() -> dict[str, Any]:
    """清空两路接收端的实收记录（便于分阶段实测）。"""
    return await _gather_receiver("/reset", method="POST")


# --------------------------------------------------------------------------- #
# 旁路采样：按来源 IP+端口选流，同一时间只采一条
# --------------------------------------------------------------------------- #

@app.post("/api/sampling/start", tags=["sampling"])
async def sampling_start(body: SamplingStartBody) -> dict[str, Any]:
    """启动一条流的旁路采样。

    - 只镜像**成功交给生产 UDP 套接字**的报文；诊断端卡住不影响转发；
    - ``max_bytes`` 为本次采样的字节上限，排队中与已发送未确认的镜像副本共同占用，
      空间不足时舍弃副本并记录缺失序号；
    - 已有活动采样会话时返回 409（同一时间只采一条）。
    """
    try:
        status = await forwarder.sampler.start_session(
            body.source_ip, body.source_port, body.max_bytes
        )
    except AlreadySamplingError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except SamplingStartError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return {"ok": True, "sampling": status}


@app.post("/api/sampling/stop", tags=["sampling"])
async def sampling_stop() -> dict[str, Any]:
    """停止采样并立即返回冻结报告：尚未确认的序号列为 ``missing.unconfirmed``。

    迟到 ACK 不会改变该报告，也不会被下一次采样计入。
    """
    try:
        report = forwarder.sampler.stop_session()
    except NoActiveSamplingError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return {"ok": True, "report": report}


@app.get("/api/sampling", tags=["sampling"])
async def sampling_status() -> dict[str, Any]:
    """采样状态：活动中返回实时预算/确认/缺失；停采后返回冻结报告。"""
    return forwarder.sampler.status()


@app.get("/api/sampling/samples", tags=["sampling"])
async def sampling_samples() -> dict[str, Any]:
    """已确认样本（含原始字节 ``raw_b64``、流内序号、实际出口）与缺失序号。"""
    return forwarder.sampler.samples()


@app.get("/api/sampling/report", tags=["sampling"])
async def sampling_report() -> dict[str, Any]:
    """最近一次采样的冻结报告；从未采样时 ``report=null``。"""
    report = forwarder.sampler.last_report
    return {"report": report, "frozen": report is not None}
