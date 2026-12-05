"""GSB 双上联 UDP 转发器 —— 应用包。

模块入口：
- ``app.control:app``  FastAPI 控制面 + UDP 转发器（Compose 的 forwarder 服务）
- ``app.receiver:app`` 单路上联 UDP 接收端 + 实收顺序查询（uplink-a / uplink-b 服务）
"""

__version__ = "1.0.0"
