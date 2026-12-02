"""主台进程：权威数据源、撤回生命周期管理、私有 WAL 持久化。

关键设计：
1. 每个主台实例拥有 *私有* WAL 目录（其他进程不读不写），满足
   “本地多个进程不共用文件”；WAL 仅用于主台自身重启恢复。
2. 每次启动轮换 epoch 与 HMAC 密钥 -> 旧纪元租约令牌全部失效，
   边缘重连时收到 epoch_reset 并全量重同步。
3. 撤回三态：
   - REGISTERED 登记（主台已受理，源头立即停止服务该段）
   - PROPAGATING 尚未全网生效（仍有在线/离线边缘未确认）
   - CONFIRMED  已确认全网生效（所有已知边缘均已剔除）
   无任何边缘时，登记即确认（空洞成立）。
4. 主台在每个逻辑钟 TICK 向尚未确认的边缘重发 INVALIDATE，
   断线期间的边缘会在重连 SYNC 时补收并自动销账。
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import threading
from typing import Optional

from .protocol import (LamportClock, LineServer, ServerConfig, connect,
                       err, issue_lease_token, ok)
from .stitch import build_summary


def epoch_lease_secret(master_secret: bytes, epoch: int) -> bytes:
    """主台从主密钥派生“某纪元的租约签名密钥”。

    - 主密钥本身永不离开主台进程（同时用于 WAL 信任锚与纪元绑定）。
    - 租约密钥随 SYNC 下发给边缘，边缘可在本地验签与判定到期，
      断网期间也能强制执行授权；主台重启轮换主密钥 -> 新纪元密钥，
      旧令牌立刻验签失败。
    题目不固定授权如何隔离/回收，这里用“每纪元密钥 + HMAC + 显式到期”
    实现一种可演示的方案；边缘只持有该纪元的验证密钥，无法跨纪元背书。
    """
    return hmac.new(master_secret, f"lease-secret-epoch-{epoch}".encode(),
                    hashlib.sha256).digest()


# 撤回状态
REGISTERED = "REGISTERED"
PROPAGATING = "PROPAGATING"
CONFIRMED = "CONFIRMED"


class WAL:
    """主台私有的仅追加日志（JSON Lines），每条 fsync。"""

    def __init__(self, wal_dir: str):
        os.makedirs(wal_dir, exist_ok=True)
        self.path = os.path.join(wal_dir, "main.wal")
        self._fh = open(self.path, "a", encoding="utf-8")

    def append(self, entry: dict) -> None:
        self._fh.write(json.dumps(entry, sort_keys=True) + "\n")
        self._fh.flush()
        os.fsync(self._fh.fileno())

    def close(self) -> None:
        self._fh.close()


class MainNode:
    def __init__(self, data_port: int, ctl_port: int, wal_dir: str, host: str = "127.0.0.1"):
        self.host = host
        self.wal = WAL(wal_dir)
        self.lock = threading.RLock()
        self.clock = LamportClock()

        # ---- 权威状态（全部可由 WAL 重放重建） ----
        self.epoch = 0
        self.secret = b""
        self.gt = 0
        self.channels: dict[str, dict] = {}              # ch -> {channel, ttl}
        self.paragraphs: dict[str, dict] = {}            # pid -> 段落
        self.revocations: dict[str, dict] = {}           # rid -> 撤回记录
        self.edges: dict[str, dict] = {}                 # edge_id -> 注册地址
        self.leases: dict[tuple[str, str], dict] = {}    # (edge,ch) -> 租约
        self.summary_versions: dict[str, int] = {}       # ch -> 版本
        self._rev_seq = 0

        self._replay()
        # 新启动 => 新纪元、新密钥（旧边缘令牌作废）
        with self.lock:
            self.epoch += 1
            self.secret = os.urandom(32)
            self.wal.append({"ty": "BOOT", "epoch": self.epoch,
                             "secret": self.secret.hex()})
            # 重启后所有未确认撤回需要重新推送，清空历史 ACK
            for rev in self.revocations.values():
                if rev["state"] == CONFIRMED:
                    continue
                rev["acks"] = []
                # 重启后至少经过一次 TICK 分发，登记态直接进入传播态
                rev["state"] = PROPAGATING if rev["pending_edges"] else CONFIRMED
                if not rev["pending_edges"]:
                    rev["confirmed_at"] = rev["confirmed_at"] or self.gt

        self.data_server = LineServer(
            ServerConfig(host, data_port, "main-data"), self._handle)
        self.ctl_server = LineServer(
            ServerConfig(host, ctl_port, "main-ctl"), self._handle_ctl)

    # ------------------------------------------------------------------ #
    # WAL 重放
    # ------------------------------------------------------------------ #
    def _replay(self) -> None:
        if not os.path.exists(self.wal.path):
            return
        with open(self.wal.path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                e = json.loads(line)
                ty = e["ty"]
                if ty == "BOOT":
                    self.epoch = e["epoch"]
                    self.secret = bytes.fromhex(e["secret"])
                elif ty == "CHANNEL":
                    self.channels[e["channel"]] = {"channel": e["channel"], "ttl": e["ttl"]}
                    self.summary_versions.setdefault(e["channel"], 0)
                elif ty == "PARAGRAPH":
                    p = {k: e[k] for k in ("id", "channel", "seq", "text", "status", "lt")}
                    self.paragraphs[p["id"]] = p
                elif ty == "SET_STATUS":
                    self.paragraphs[e["pid"]]["status"] = e["status"]
                elif ty == "EDGE":
                    self.edges[e["edge_id"]] = {"id": e["edge_id"],
                                                "host": e["host"], "data_port": e["data_port"]}
                elif ty == "LEASE":
                    self.leases[(e["edge"], e["channel"])] = {
                        "edge": e["edge"], "channel": e["channel"],
                        "iat": e["iat"], "exp": e["exp"]}
                elif ty == "REVOCATION":
                    self._rev_seq += 1
                    self.revocations[e["rid"]] = {
                        "id": e["rid"], "channel": e["channel"],
                        "paragraph_id": e["pid"], "requested_at": e["requested_at"],
                        "confirmed_at": None, "state": e["state"],
                        "pending_edges": list(e["pending_edges"]), "acks": []}
                elif ty == "REV_ACK":
                    rev = self.revocations[e["rid"]]
                    rev["acks"].append(e["edge"])
                    if e["edge"] in rev["pending_edges"]:
                        rev["pending_edges"].remove(e["edge"])
                elif ty == "REV_STATE":
                    self.revocations[e["rid"]]["state"] = e["state"]
                elif ty == "REV_CONFIRM":
                    rev = self.revocations[e["rid"]]
                    rev["state"] = CONFIRMED
                    rev["confirmed_at"] = e["at"]
                    rev["pending_edges"] = []

    # ------------------------------------------------------------------ #
    # 辅助
    # ------------------------------------------------------------------ #
    def _bump_version(self, channel: str) -> None:
        self.summary_versions[channel] = self.summary_versions.get(channel, 0) + 1

    def _revoked_for(self, channel: str) -> set[str]:
        return {r["paragraph_id"] for r in self.revocations.values()
                if r["channel"] == channel}

    def _rev_watermark(self, channel: str) -> int:
        marks = [r["confirmed_at"] for r in self.revocations.values()
                 if r["channel"] == channel and r["confirmed_at"] is not None]
        return max(marks, default=0)

    def _snapshot(self, edge_id: str, channel: Optional[str]) -> dict:
        chans = [channel] if channel else sorted(self.channels)
        out = []
        lease_secret = epoch_lease_secret(self.secret, self.epoch)
        for ch in chans:
            if ch not in self.channels:
                continue
            ttl = self.channels[ch]["ttl"]
            exp = self.gt + ttl
            token = issue_lease_token(lease_secret, edge_id, ch, self.epoch,
                                      self.gt, exp)
            self.leases[(edge_id, ch)] = {"edge": edge_id, "channel": ch,
                                          "iat": self.gt, "exp": exp}
            self.wal.append({"ty": "LEASE", "edge": edge_id, "channel": ch,
                             "iat": self.gt, "exp": exp})
            revoked = self._revoked_for(ch)
            # 边缘全量同步即视为补收所有撤回（含尚未确认的），予以销账
            for rev in self.revocations.values():
                if rev["channel"] != ch or rev["state"] == CONFIRMED:
                    continue
                if edge_id in rev["pending_edges"]:
                    rev["pending_edges"].remove(edge_id)
                    rev["acks"].append(edge_id)
                    self.wal.append({"ty": "REV_ACK", "rid": rev["id"],
                                     "edge": edge_id, "at": self.gt})
                    if not rev["pending_edges"]:
                        rev["state"] = CONFIRMED
                        rev["confirmed_at"] = self.gt
                        self.wal.append({"ty": "REV_CONFIRM", "rid": rev["id"],
                                         "at": self.gt})
                    elif rev["state"] == REGISTERED:
                        rev["state"] = PROPAGATING
                        self.wal.append({"ty": "REV_STATE", "rid": rev["id"],
                                         "state": PROPAGATING})
                # 即便不在 pending（其他边缘的撤回），快照也带上完整撤回集合
            summary = build_summary(ch, list(self.paragraphs.values()),
                                    self._revoked_for(ch),
                                    self.summary_versions.get(ch, 0))
            out.append({
                "channel": ch,
                "lease": {"token": token, "epoch": self.epoch,
                          "issued_at": self.gt, "expire_at": exp, "ttl": ttl},
                "summary": summary,
                "revoked": sorted(self._revoked_for(ch)),
                "rev_watermark": self._rev_watermark(ch),
                "paragraphs": [dict(p) for p in self.paragraphs.values()
                               if p["channel"] == ch],
            })
        return {"epoch": self.epoch, "gt": self.gt,
                "verify_key": lease_secret.hex(),
                "channels": out}

    # ------------------------------------------------------------------ #
    # 数据面请求
    # ------------------------------------------------------------------ #
    def _handle(self, msg: dict, clock: LamportClock) -> dict:
        kind = msg["kind"]
        p = msg["payload"]
        with self.lock:
            if kind == "PING":
                return ok(epoch=self.epoch, gt=self.gt)

            if kind == "CREATE_CHANNEL":
                ch = p["channel"]
                if ch in self.channels:
                    return err("DUPLICATE_CHANNEL")
                self.channels[ch] = {"channel": ch, "ttl": int(p["ttl"])}
                self.summary_versions.setdefault(ch, 0)
                self.wal.append({"ty": "CHANNEL", "channel": ch, "ttl": int(p["ttl"])})
                return ok(channel=ch, ttl=int(p["ttl"]))

            if kind == "PUBLISH":
                pid = p["id"]
                if pid in self.paragraphs:
                    return err("DUPLICATE_PARAGRAPH")
                if p["channel"] not in self.channels:
                    return err("UNKNOWN_CHANNEL")
                status = p.get("status", "REHEARSAL")
                para = {"id": pid, "channel": p["channel"], "seq": int(p["seq"]),
                        "text": p["text"], "status": status, "lt": clock.tick()}
                self.paragraphs[pid] = para
                self.wal.append({"ty": "PARAGRAPH", **para})
                if status == "APPROVED":
                    self._bump_version(para["channel"])
                return ok(paragraph=para)

            if kind == "AUTHORIZE":
                para = self.paragraphs.get(p["id"])
                if para is None:
                    return err("UNKNOWN_PARAGRAPH")
                para["status"] = "APPROVED"
                self._bump_version(para["channel"])
                self.wal.append({"ty": "SET_STATUS", "pid": para["id"],
                                 "status": "APPROVED"})
                return ok(paragraph=dict(para),
                         summary_version=self.summary_versions[para["channel"]])

            if kind == "REGISTER_EDGE":
                eid = p["edge_id"]
                self.edges[eid] = {"id": eid, "host": p.get("host", self.host),
                                   "data_port": int(p["data_port"])}
                self.wal.append({"ty": "EDGE", "edge_id": eid,
                                 "host": self.edges[eid]["host"],
                                 "data_port": self.edges[eid]["data_port"]})
                return ok(edge_id=eid, epoch=self.epoch)

            if kind == "SYNC":
                eid = p["edge_id"]
                if eid not in self.edges:
                    return err("UNKNOWN_EDGE")
                epoch_reset = int(p.get("epoch", 0)) != self.epoch
                snap = self._snapshot(eid, p.get("channel"))
                snap["epoch_reset"] = epoch_reset
                return ok(**snap)

            if kind == "REVOKE":
                para = self.paragraphs.get(p["paragraph_id"])
                if para is None:
                    return err("UNKNOWN_PARAGRAPH")
                if para["channel"] != p["channel"]:
                    return err("CHANNEL_MISMATCH")
                if para["id"] in self._revoked_for(para["channel"]):
                    return err("ALREADY_REVOKED")
                self._rev_seq += 1
                rid = f"rev-{self._rev_seq}"
                pending = sorted(self.edges)
                # 登记：源头即刻停服（版本已递增），全网状态等 TICK 分发后推进
                rev = {"id": rid, "channel": para["channel"],
                       "paragraph_id": para["id"], "requested_at": self.gt,
                       "confirmed_at": None,
                       "state": REGISTERED, "pending_edges": pending, "acks": []}
                self.revocations[rid] = rev
                self.wal.append({"ty": "REVOCATION", "rid": rid, "pid": para["id"],
                                 "channel": para["channel"], "requested_at": self.gt,
                                 "state": REGISTERED, "pending_edges": list(pending)})
                # 源头立即停止服务，摘要版本递增（旧游标即刻作废）
                self._bump_version(para["channel"])
                return ok(revocation=self._public_rev(rev))

            if kind == "GET_REVOCATION":
                rev = self.revocations.get(p["id"])
                if rev is None:
                    return err("UNKNOWN_REVOCATION")
                return ok(revocation=self._public_rev(rev))

            if kind == "LIST_RESTRICTIONS":
                items = [self._public_rev(r) for r in self.revocations.values()]
                by_channel: dict[str, dict] = {}
                for r in items:
                    slot = by_channel.setdefault(
                        r["channel"], {"channel": r["channel"], "states": set(),
                                       "revocations": []})
                    slot["states"].add(r["state"])
                    slot["revocations"].append(r["id"])
                channels = []
                for ch in sorted(by_channel):
                    slot = by_channel[ch]
                    channels.append({"channel": ch,
                                     "states": sorted(slot["states"]),
                                     "revocations": sorted(slot["revocations"])})
                return ok(revocations=items, channels=channels, gt=self.gt)

            if kind == "LIST_CHANNELS":
                return ok(channels=[{
                    "channel": ch, "ttl": meta["ttl"],
                    "summary_version": self.summary_versions.get(ch, 0),
                    "paragraphs": sum(1 for q in self.paragraphs.values()
                                      if q["channel"] == ch),
                    "revoked": sorted(self._revoked_for(ch)),
                } for ch, meta in sorted(self.channels.items())])

            if kind == "READ_PARAGRAPH":
                return self._origin_read(p)

            if kind == "GET_SUMMARY":
                ch = p["channel"]
                if ch not in self.channels:
                    return err("UNKNOWN_CHANNEL")
                return ok(summary=build_summary(
                    ch, list(self.paragraphs.values()), self._revoked_for(ch),
                    self.summary_versions.get(ch, 0)))

            return err("UNKNOWN_KIND", kind=kind)

    def _origin_read(self, p: dict) -> dict:
        para = self.paragraphs.get(p["paragraph_id"])
        if para is None:
            return err("UNKNOWN_PARAGRAPH")
        if para["channel"] != p["channel"]:
            return err("CHANNEL_MISMATCH")
        if para["id"] in self._revoked_for(para["channel"]):
            return err("REVOKED")  # 撤回优先于授权状态
        if para["status"] != "APPROVED":
            return err("NOT_AUTHORIZED", status=para["status"])
        return ok(paragraph=dict(para))

    def _public_rev(self, rev: dict) -> dict:
        return {"id": rev["id"], "channel": rev["channel"],
                "paragraph_id": rev["paragraph_id"],
                "requested_at": rev["requested_at"],
                "confirmed_at": rev["confirmed_at"],
                "state": rev["state"],
                "pending_edges": sorted(rev["pending_edges"]),
                "acks": sorted(rev["acks"])}

    # ------------------------------------------------------------------ #
    # 控制面：逻辑钟 / 关停
    # ------------------------------------------------------------------ #
    def _handle_ctl(self, msg: dict, clock: LamportClock) -> dict:
        kind = msg["kind"]
        p = msg["payload"]
        if kind == "PING":
            return ok(role="main", epoch=self.epoch, gt=self.gt)
        if kind == "TICK":
            with self.lock:
                self.gt = max(self.gt, int(p["gt"]))
            self._dispatch_pending()  # 锁外发网络，避免长占锁
            return ok(gt=self.gt)
        if kind == "SHUTDOWN":
            threading.Thread(target=self._shutdown, daemon=True).start()
            return ok()
        return err("UNKNOWN_KIND", kind=kind)

    def _dispatch_pending(self) -> None:
        """每个 TICK：推进登记态并向所有未确认边缘重发 INVALIDATE。"""
        with self.lock:
            for rev in self.revocations.values():
                if rev["state"] != REGISTERED:
                    continue
                if not rev["pending_edges"]:
                    rev["state"] = CONFIRMED
                    rev["confirmed_at"] = self.gt
                    self.wal.append({"ty": "REV_CONFIRM", "rid": rev["id"],
                                     "at": self.gt})
                else:
                    rev["state"] = PROPAGATING
                    self.wal.append({"ty": "REV_STATE", "rid": rev["id"],
                                     "state": PROPAGATING})
            todo = [(dict(r), dict(e)) for r in self.revocations.values()
                    if r["state"] == PROPAGATING
                    for eid in list(r["pending_edges"])
                    for e in [self.edges.get(eid)] if e]
        for rev, edge in todo:
            try:
                jl = connect(edge["host"], edge["data_port"], timeout=1.0)
            except OSError:
                continue  # 边缘离线/断链：下个 TICK 再试
            try:
                stamp = self.clock.tick()
                jl.send({"id": stamp, "lt": stamp,
                         "kind": "INVALIDATE",
                         "payload": {"rid": rev["id"], "channel": rev["channel"],
                                     "paragraph_id": rev["paragraph_id"],
                                     "epoch": self.epoch, "gt": self.gt}})
                resp = jl.recv()
            except (OSError, EOFError):
                jl.close()
                continue
            jl.close()
            if not resp or resp["payload"].get("status") != "OK":
                continue
            with self.lock:
                cur = self.revocations.get(rev["id"])
                if cur is None or cur["state"] != PROPAGATING:
                    continue
                if edge["id"] in cur["pending_edges"]:
                    cur["pending_edges"].remove(edge["id"])
                    cur["acks"].append(edge["id"])
                    self.wal.append({"ty": "REV_ACK", "rid": cur["id"],
                                     "edge": edge["id"], "at": self.gt})
                if not cur["pending_edges"]:
                    cur["state"] = CONFIRMED
                    cur["confirmed_at"] = self.gt
                    self.wal.append({"ty": "REV_CONFIRM", "rid": cur["id"],
                                     "at": self.gt})

    def _shutdown(self) -> None:
        self.data_server.stop()
        self.ctl_server.stop()
        self.wal.close()
        # 所有服务线程均为 daemon，关闭监听套接字后主动退出进程
        os._exit(0)

    def serve_forever(self) -> None:
        self.data_server.start()
        self.ctl_server.start()
        print(f"[main] data={self.data_server.port} ctl={self.ctl_server.port} "
              f"epoch={self.epoch} wal={self.wal.path}", flush=True)
        threading.Event().wait()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-port", type=int, required=True)
    ap.add_argument("--ctl-port", type=int, required=True)
    ap.add_argument("--wal-dir", required=True)
    args = ap.parse_args()
    MainNode(args.data_port, args.ctl_port, args.wal_dir).serve_forever()


if __name__ == "__main__":
    main()
