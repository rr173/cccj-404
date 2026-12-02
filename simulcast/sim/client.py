"""主持人/授权人命令行客户端：对主台或边缘发起 NDJSON RPC。

用法示例（端口从启动日志或 run 目录事件中获得）：
  python3 -m sim.client --addr 127.0.0.1:60257 ping
  python3 -m sim.client --addr 127.0.0.1:60257 channels
  python3 -m sim.client --addr 127.0.0.1:60257 revoke --channel A --paragraph a2
  python3 -m sim.client --addr 127.0.0.1:60257 rev-status --id rev-1
  python3 -m sim.client --addr 127.0.0.1:60257 restrictions
  python3 -m sim.client --addr 127.0.0.1:42765 read-summary --channel A
"""

from __future__ import annotations

import argparse
import json
import sys

from .protocol import LamportClock, rpc


def main() -> int:
    ap = argparse.ArgumentParser(description="同传系统 RPC 客户端")
    ap.add_argument("--addr", required=True, help="host:port（节点 data 端口）")
    sub = ap.add_subparsers(dest="cmd", required=True)

    sub.add_parser("ping")
    sub.add_parser("channels")
    sub.add_parser("restrictions")
    sub.add_parser("cache")

    p = sub.add_parser("create-channel"); p.add_argument("--channel", required=True)
    p.add_argument("--ttl", type=int, required=True)

    p = sub.add_parser("publish")
    p.add_argument("--id", required=True); p.add_argument("--channel", required=True)
    p.add_argument("--seq", type=int, required=True); p.add_argument("--text", required=True)
    p.add_argument("--status", default="REHEARSAL", choices=["APPROVED", "REHEARSAL"])

    p = sub.add_parser("authorize"); p.add_argument("--id", required=True)

    p = sub.add_parser("revoke")
    p.add_argument("--channel", required=True)
    p.add_argument("--paragraph", required=True)

    p = sub.add_parser("rev-status"); p.add_argument("--id", required=True)

    p = sub.add_parser("register-edge")
    p.add_argument("--edge-id", required=True); p.add_argument("--data-port", type=int, required=True)

    p = sub.add_parser("sync"); p.add_argument("--channel", default=None)

    p = sub.add_parser("read-summary")
    p.add_argument("--channel", required=True); p.add_argument("--cursor", default=None)

    p = sub.add_parser("read-paragraph")
    p.add_argument("--channel", required=True); p.add_argument("--paragraph", required=True)

    args = ap.parse_args()
    host, port = args.addr.rsplit(":", 1)
    clock = LamportClock()
    kind, payload = _build(args)
    resp = rpc(host, int(port), kind, payload, clock, timeout=5.0)
    print(json.dumps(resp["payload"], ensure_ascii=False, indent=2, sort_keys=True))
    return 0 if resp["payload"].get("status") in (None, "OK") else 1


def _build(a: argparse.Namespace) -> tuple[str, dict]:
    c = a.cmd
    if c == "ping":
        return "PING", {}
    if c == "channels":
        return "LIST_CHANNELS", {}
    if c == "restrictions":
        return "LIST_RESTRICTIONS", {}
    if c == "cache":
        return "GET_CACHE", {}
    if c == "create-channel":
        return "CREATE_CHANNEL", {"channel": a.channel, "ttl": a.ttl}
    if c == "publish":
        return "PUBLISH", {"id": a.id, "channel": a.channel, "seq": a.seq,
                           "text": a.text, "status": a.status}
    if c == "authorize":
        return "AUTHORIZE", {"id": a.id}
    if c == "revoke":
        return "REVOKE", {"channel": a.channel, "paragraph_id": a.paragraph}
    if c == "rev-status":
        return "GET_REVOCATION", {"id": a.id}
    if c == "register-edge":
        return "REGISTER_EDGE", {"edge_id": a.edge_id, "data_port": a.data_port}
    if c == "sync":
        return "SYNC", {"channel": a.channel}
    if c == "read-summary":
        return "READ_SUMMARY", {"channel": a.channel, "cursor": a.cursor}
    if c == "read-paragraph":
        return "READ_PARAGRAPH", {"channel": a.channel,
                                  "paragraph_id": a.paragraph}
    raise ValueError(c)


if __name__ == "__main__":
    sys.exit(main())
