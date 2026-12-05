"""运行配置：全部来自环境变量，便于 Docker Compose 与本地裸进程共用同一份代码。"""

from __future__ import annotations

import os
from dataclasses import dataclass


def _env_str(name: str, default: str) -> str:
    value = os.environ.get(name)
    return value if value is not None and value != "" else default


def _env_int(name: str, default: int) -> int:
    try:
        return int(_env_str(name, str(default)))
    except ValueError:
        return default


def _env_float(name: str, default: float) -> float:
    try:
        return float(_env_str(name, str(default)))
    except ValueError:
        return default


def _env_bool(name: str, default: bool = False) -> bool:
    raw = _env_str(name, "true" if default else "false").lower()
    return raw in ("1", "true", "yes", "on", "y")


@dataclass(frozen=True)
class LinkEndpoint:
    """一条上联线路的发送目标（UDP 接收端）与其控制面查询地址。"""

    id: str
    host: str
    udp_port: int
    http_url: str

    @property
    def udp_target(self) -> tuple[str, int]:
        return (self.host, self.udp_port)


@dataclass(frozen=True)
class Settings:
    # 设备遥测入口（UDP）
    ingest_host: str
    ingest_port: int
    # 行为参数
    idle_timeout: float          # 流队列清空后，空闲多久才允许重新选路（秒）
    rebalance_interval: float    # 空闲回切巡检周期（秒）
    flow_queue_max: int          # 每条流的积压队列上限（报文数）
    trace_max: int               # 转发侧发送轨迹保留条数
    gate_initially_paused: bool  # 启动时是否默认暂停出包
    diag_host: str               # 独立诊断接收端（旁路镜像的 UDP 目标）
    diag_udp_port: int
    diag_http_url: str           # 诊断接收端查询地址（文档/演示用）
    diag_ack_bind_host: str      # 转发器接收诊断端 ACK 的本地地址
    diag_ack_bind_port: int      # 0 = 由系统分配（测试用）；Compose 显式暴露
    links: tuple[LinkEndpoint, ...]

    @classmethod
    def from_env(cls) -> "Settings":
        links = (
            LinkEndpoint(
                id=_env_str("LINK_A_ID", "A"),
                host=_env_str("LINK_A_HOST", "127.0.0.1"),
                udp_port=_env_int("LINK_A_UDP_PORT", 9001),
                http_url=_env_str("LINK_A_HTTP_URL", "http://127.0.0.1:8081"),
            ),
            LinkEndpoint(
                id=_env_str("LINK_B_ID", "B"),
                host=_env_str("LINK_B_HOST", "127.0.0.1"),
                udp_port=_env_int("LINK_B_UDP_PORT", 9002),
                http_url=_env_str("LINK_B_HTTP_URL", "http://127.0.0.1:8082"),
            ),
        )
        return cls(
            ingest_host=_env_str("INGEST_HOST", "0.0.0.0"),
            ingest_port=_env_int("INGEST_PORT", 5000),
            idle_timeout=_env_float("IDLE_TIMEOUT", 5.0),
            rebalance_interval=_env_float("REBALANCE_INTERVAL", 0.25),
            flow_queue_max=_env_int("FLOW_QUEUE_MAX", 10000),
            trace_max=_env_int("TRACE_MAX", 5000),
            gate_initially_paused=_env_bool("GATE_INITIALLY_PAUSED", False),
            diag_host=_env_str("DIAG_HOST", "127.0.0.1"),
            diag_udp_port=_env_int("DIAG_UDP_PORT", 9100),
            diag_http_url=_env_str("DIAG_HTTP_URL", "http://127.0.0.1:8083"),
            diag_ack_bind_host=_env_str("DIAG_ACK_BIND_HOST", "0.0.0.0"),
            diag_ack_bind_port=_env_int("DIAG_ACK_BIND_PORT", 9200),
            links=links,
        )
