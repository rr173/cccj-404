"""边缘节点进程：缓存两个频道的拼接摘要，按到期租约服务本地观众。

断链模型：编排器通过控制面 SET_LINK up/down 翻转 data_link 闸门；
down 时边缘拒绝一切通往主台的数据请求（模拟连接中断），但继续用
本地缓存与未到期租约服务有权服务的频道。

租约/撤回执行（本地强制，不依赖主台在线）：
- 读摘要分页：租约必须未到期；游标绑定摘要版本，撤回重拼后版本变化
  -> STALE_CURSOR，旧读端无法继续读到受影响摘要。
- 读原文：授权状态 + 撤回集合双重检查；演练段落返回 NOT_AUTHORIZED。
- 收到 INVALIDATE：立即从缓存摘要剔除段落、版本 +1、记录撤回，幂等。
- 重启：进程内状态全部丢失（不共享文件），靠 SYNC 全量重放重建。
"""

from __future__ import annotations

import argparse
import os
import threading
from typing import Optional

from .protocol import (LamportClock, LineServer, ServerConfig, err, ok,
                       verify_lease_token)
from .stitch import build_summary, paginate


class EdgeNode:
    def __init__(self, edge_id: str, main_host: str, main_data_port: int,
                 data_port: int, ctl_port: int, host: str = "127.0.0.1"):
        self.id = edge_id
        self.main_host = main_host
        self.main_data_port = main_data_port
        self.lock = threading.RLock()
        self.clock = LamportClock()
        self.gt = 0
        self.data_link = True
        self.epoch = 0  # 心跳所知的当前纪元；首次 SYNC 后由主台确立
        self.synced_epoch = -1  # 已持有完整缓存/密钥的纪元
        self.verify_key = b""  # 主台派生的每纪元租约校验密钥

        # ch -> {"lease": payload, "token": str, "summary": dict,
        #        "revoked": set, "watermark": int, "paragraphs": list}
        self.cache: dict[str, dict] = {}

        self.data_server = LineServer(
            ServerConfig(host, data_port, f"edge-{edge_id}-data"), self._handle)
        self.ctl_server = LineServer(
            ServerConfig(host, ctl_port, f"edge-{edge_id}-ctl"), self._handle_ctl)

    # ------------------------------------------------------------------ #
    def _active(self, ch: str) -> Optional[dict]:
        """返回频道缓存；租约缺失/过期返回错误字典。"""
        entry = self.cache.get(ch)
        if entry is None:
            return {"__err__": err("NO_LEASE", channel=ch)}
        # 独立验签租约令牌：主台不可达时也能在本地判定授权真伪与归属
        claims = verify_lease_token(self.verify_key, entry["token"])
        if not claims or claims.get("c") != ch or claims.get("e") != self.id \
                or claims.get("ep") != self.epoch:
            return {"__err__": err("INVALID_LEASE_TOKEN", channel=ch)}
        if claims.get("exp") != entry["lease"]["expire_at"]:
            return {"__err__": err("INVALID_LEASE_TOKEN", channel=ch)}
        if self.gt >= entry["lease"]["expire_at"]:
            return {"__err__": err("LEASE_EXPIRED", channel=ch,
                                   expire_at=entry["lease"]["expire_at"],
                                   gt=self.gt)}
        return entry

    def _apply_revocation(self, ch: str, pid: str) -> None:
        """本地执行撤回：剔除原文与摘要内容、摘要版本 +1。调用方持锁。"""
        entry = self.cache.get(ch)
        if entry is None:
            return
        if pid not in entry["revoked"]:
            entry["revoked"].add(pid)
        for para in entry["paragraphs"]:
            if para["id"] == pid:
                para["status"] = "REVOKED"
        entry["summary"] = build_summary(ch, entry["paragraphs"],
                                         entry["revoked"],
                                         entry["summary"]["version"] + 1)
        entry["watermark"] = max(entry["watermark"], self.gt)

    # ------------------------------------------------------------------ #
    def _handle(self, msg: dict, clock: LamportClock) -> dict:
        kind = msg["kind"]
        p = msg["payload"]
        with self.lock:
            if kind == "PING":
                return ok(role="edge", edge=self.id, gt=self.gt,
                         link=self.data_link, epoch=self.epoch,
                         channels=sorted(self.cache))

            if kind == "INVALIDATE":
                # 主台直连推送。断网是双向的：链路闸门关闭时一并拒绝，
                # 重连后由 SYNC 快照补收回撤并销账。
                if not self.data_link:
                    return err("LINK_DOWN")
                # 主台直连推送（断链时连不进来，重连后由 SYNC 补收）
                if int(p.get("epoch", -1)) != self.epoch:
                    return err("EPOCH_MISMATCH")  # 主台会在重连 SYNC 后再推
                self._apply_revocation(p["channel"], p["paragraph_id"])
                return ok(edge=self.id, rid=p["rid"],
                         summary_version=self.cache[p["channel"]]["summary"]["version"])

            if kind == "SYNC":
                return self._sync(p, clock)

            if kind == "READ_SUMMARY":
                ch = p["channel"]
                entry = self._active(ch)
                if "__err__" in entry:
                    return entry["__err__"]
                return ok(channel=ch, lease=entry["lease"],
                         page=paginate(entry["summary"], p.get("cursor")))

            if kind == "READ_PARAGRAPH":
                ch = p["channel"]
                entry = self._active(ch)
                if "__err__" in entry:
                    return entry["__err__"]
                para = next((q for q in entry["paragraphs"]
                             if q["id"] == p["paragraph_id"]), None)
                if para is None:
                    return err("UNKNOWN_PARAGRAPH")
                if para["channel"] != ch:
                    return err("CHANNEL_MISMATCH")
                if para["id"] in entry["revoked"]:
                    return err("REVOKED")  # 撤回优先：即使缓存状态未同步也拦截
                if para["status"] != "APPROVED":
                    return err("NOT_AUTHORIZED", status=para["status"])
                return ok(paragraph=dict(para))

            if kind == "GET_CACHE":  # 供编排器检查内部状态
                return ok(edge=self.id, gt=self.gt, link=self.data_link,
                         epoch=self.epoch,
                         channels={ch: {
                             "lease": e["lease"],
                             "summary": e["summary"],
                             "revoked": sorted(e["revoked"]),
                             "watermark": e["watermark"]}
                             for ch, e in sorted(self.cache.items())})

            return err("UNKNOWN_KIND", kind=kind)

    def _sync(self, p: dict, clock: LamportClock) -> dict:
        if not self.data_link:
            return err("LINK_DOWN")
        from .protocol import rpc
        try:
            resp = rpc(self.main_host, self.main_data_port, "SYNC",
                       {"edge_id": self.id, "epoch": self.epoch,
                        "channel": p.get("channel")}, clock, timeout=3.0)
        except (OSError, EOFError) as exc:
            return err("MAIN_UNREACHABLE", detail=repr(exc))
        body = resp["payload"]
        if body.get("status") != "OK":
            return body
        with self.lock:
            # epoch_reset 的语义：本地没有该纪元的完整缓存，必须全量重建
            epoch_reset = int(body["epoch"]) != self.synced_epoch
            if epoch_reset:
                self.cache.clear()  # 主台重启：旧纪元令牌/缓存整体作废
            self.epoch = body["epoch"]
            self.synced_epoch = int(body["epoch"])
            self.verify_key = bytes.fromhex(body["verify_key"])
            for snap in body["channels"]:
                ch = snap["channel"]
                revoked = set(snap["revoked"])
                self.cache[ch] = {
                    "lease": snap["lease"],
                    "token": snap["lease"]["token"],
                    "summary": snap["summary"],
                    "revoked": revoked,
                    "watermark": snap["rev_watermark"],
                    "paragraphs": snap["paragraphs"],
                }
        return ok(edge=self.id, epoch=self.epoch, epoch_reset=epoch_reset,
                 channels=[s["channel"] for s in body["channels"]],
                 leases={s["channel"]: s["lease"] for s in body["channels"]},
                 verify_key_len=len(self.verify_key))

    # ------------------------------------------------------------------ #
    def _handle_ctl(self, msg: dict, clock: LamportClock) -> dict:
        kind = msg["kind"]
        p = msg["payload"]
        if kind == "PING":
            return ok(role="edge", edge=self.id, gt=self.gt, link=self.data_link)
        if kind == "TICK":
            with self.lock:
                self.gt = max(self.gt, int(p["gt"]))
            self._epoch_heartbeat(clock)
            return ok(gt=self.gt)
        if kind == "SET_LINK":
            with self.lock:
                self.data_link = bool(p["up"])
            return ok(edge=self.id, link=self.data_link)
        if kind == "REDIRECT_MAIN":
            # 主台重启后端口可能变化：更新地址，并标记本地纪元未知，
            # 下一次 SYNC 必然走 epoch_reset 全量重同步
            with self.lock:
                self.main_host = p.get("host", self.main_host)
                self.main_data_port = int(p["data_port"])
                self.epoch = 0
                self.synced_epoch = -1
                self.cache.clear()
                self.verify_key = b""
            return ok(edge=self.id, main_data_port=self.main_data_port)
        if kind == "SHUTDOWN":
            threading.Thread(target=self._shutdown, daemon=True).start()
            return ok()
        return err("UNKNOWN_KIND", kind=kind)

    def _epoch_heartbeat(self, clock: LamportClock) -> None:
        """链路畅通时每个逻辑钟探测主台纪元。

        - 探测失败（真实断网）：保留缓存与租约继续服务（分区容忍）。
        - 发现纪元变化（主台已重启轮换密钥）：立即清空缓存与验证密钥，
          旧令牌在重新 SYNC 前一律失效，防止旧授权在主台换代后被继续使用。
        """
        if not self.data_link:
            return
        from .protocol import rpc
        try:
            resp = rpc(self.main_host, self.main_data_port, "PING", {},
                       clock, timeout=1.0)
        except (OSError, EOFError):
            return
        epoch = resp["payload"].get("epoch")
        if epoch is None or epoch == self.epoch:
            return
        with self.lock:
            self.cache.clear()
            self.verify_key = b""
            self.epoch = int(epoch)
            self.synced_epoch = -1  # 只更新了认知纪元，缓存需等显式 SYNC 重建

    def _shutdown(self) -> None:
        self.data_server.stop()
        self.ctl_server.stop()
        os._exit(0)  # 服务线程均为 daemon，关闭监听后主动退出

    def serve_forever(self) -> None:
        self.data_server.start()
        self.ctl_server.start()
        print(f"[edge:{self.id}] data={self.data_server.port} "
              f"ctl={self.ctl_server.port} main={self.main_data_port}", flush=True)
        threading.Event().wait()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--edge-id", required=True)
    ap.add_argument("--main-host", default="127.0.0.1")
    ap.add_argument("--main-data-port", type=int, required=True)
    ap.add_argument("--data-port", type=int, required=True)
    ap.add_argument("--ctl-port", type=int, required=True)
    args = ap.parse_args()
    EdgeNode(args.edge_id, args.main_host, args.main_data_port,
             args.data_port, args.ctl_port).serve_forever()


if __name__ == "__main__":
    main()
