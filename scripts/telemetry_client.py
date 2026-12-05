#!/usr/bin/env python3
"""设备遥测发生器 / API 示例配套客户端（仅用标准库）。

每个 ``--flow`` 对应一个独立 UDP socket（即一个独立来源端口），转发器据此把它
识别为一条流。报文为 JSON，携带 flow 名与流内序号，接收端可直接核对顺序。

示例：

    # 主机上向 Compose 映射出的入口发 2 条流、每流 10 包
    python scripts/telemetry_client.py --host 127.0.0.1 --port 5000 --flows 2 --per-flow 10

    # 持续打流（Ctrl-C 停止），供 docker compose --profile demo 使用
    python scripts/telemetry_client.py --host forwarder --port 5000 --flows 3 --per-flow 0 --interval 1
"""

from __future__ import annotations

import argparse
import json
import socket
import sys
import time


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="GSB 设备遥测 UDP 发生器")
    p.add_argument("--host", default="127.0.0.1", help="转发器入口地址（默认 127.0.0.1）")
    p.add_argument("--port", type=int, default=5000, help="转发器 UDP 入口端口（默认 5000）")
    p.add_argument("--bind-host", default="127.0.0.1", help="本机绑定地址（需与 --host 同族）")
    p.add_argument("--flows", type=int, default=2, help="流数量=独立源端口数量（默认 2）")
    p.add_argument("--per-flow", type=int, default=10,
                   help="每流发送包数；0 表示持续发送直到 Ctrl-C（默认 10）")
    p.add_argument("--interval", type=float, default=0.05, help="每轮发送间隔秒（默认 0.05）")
    p.add_argument("--prefix", default="TELE", help="报文 label 前缀")
    return p.parse_args()


def main() -> int:
    args = parse_args()
    if args.flows < 1:
        print("--flows must be >= 1", file=sys.stderr)
        return 2

    sockets: list[socket.socket] = []
    for i in range(args.flows):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.bind((args.bind_host, 0))
        sockets.append(sock)
        print(f"flow demo-{i} source={sock.getsockname()[0]}:{sock.getsockname()[1]} -> "
              f"{args.host}:{args.port}", flush=True)

    round_no = 0
    try:
        while args.per_flow == 0 or round_no < args.per_flow:
            for i, sock in enumerate(sockets):
                seq = round_no
                payload = json.dumps({
                    "flow": f"demo-{i}",
                    "seq": seq,
                    "label": f"{args.prefix}-F{i}-{seq}",
                    "ts": time.time(),
                }).encode("utf-8")
                sock.sendto(payload, (args.host, args.port))
            round_no += 1
            if args.per_flow != 0 and round_no >= args.per_flow:
                break
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\nstopped by Ctrl-C", flush=True)
    finally:
        for sock in sockets:
            sock.close()

    print(f"sent {round_no * args.flows} datagrams ({round_no} rounds x {args.flows} flows)", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
