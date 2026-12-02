"""传输与数据结构：NDJSON over TCP、Lamport 逻辑钟、租约令牌、分页游标。

设计要点：
- 所有进程间通信都是 TCP 上的行分隔 JSON（NDJSON），进程之间不共用任何文件。
- 每条消息带 Lamport 时间戳 lt；接收方按规则推进本地逻辑钟。
- 全局测试时钟 gt 由编排器以 TICK 控制消息显式推进；租约到期判断只看 gt，
  这样断网期间边缘节点的时间判断与测试用例完全一致、可重放。
- 租约令牌带 HMAC，边缘节点凭主台密钥校验；主台重启轮换密钥/纪元，
  旧纪元令牌全部作废。
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import socket
from dataclasses import dataclass
from typing import Any, Callable, Optional


# --------------------------------------------------------------------------- #
# 行分隔 JSON 连接封装
# --------------------------------------------------------------------------- #
class JL:
    """一条 TCP 连接上的 NDJSON 帧读写（每条消息一行 JSON）。"""

    def __init__(self, conn: socket.socket, bufsize: int = 65536):
        self.conn = conn
        self._buf = b""
        self.bufsize = bufsize

    def send(self, obj: dict) -> None:
        self.conn.sendall(json.dumps(obj, separators=(",", ":")).encode("utf-8") + b"\n")

    def recv(self) -> Optional[dict]:
        """读取一条消息；连接正常关闭返回 None。"""
        while b"\n" not in self._buf:
            chunk = self.conn.recv(self.bufsize)
            if not chunk:
                if self._buf:
                    raise EOFError("连接在帧中间关闭")
                return None
            self._buf += chunk
        line, self._buf = self._buf.split(b"\n", 1)
        return json.loads(line.decode("utf-8"))

    def close(self) -> None:
        try:
            self.conn.close()
        except OSError:
            pass


def connect(host: str, port: int, timeout: float = 5.0) -> JL:
    s = socket.create_connection((host, port), timeout=timeout)
    s.settimeout(timeout)
    return JL(s)


# --------------------------------------------------------------------------- #
# Lamport 逻辑钟
# --------------------------------------------------------------------------- #
class LamportClock:
    """Lamport 时间戳：本地事件 +1，收到消息取 max 后 +1。"""

    def __init__(self) -> None:
        self.t = 0

    def tick(self) -> int:
        self.t += 1
        return self.t

    def observe(self, other: int) -> int:
        self.t = max(self.t, other) + 1
        return self.t


# --------------------------------------------------------------------------- #
# RPC 调用（同步、短连接，带请求 ID 与逻辑钟）
# --------------------------------------------------------------------------- #
def rpc(host: str, port: int, kind: str, payload: dict, clock: LamportClock,
        timeout: float = 5.0) -> dict:
    """发起一次请求/响应 RPC，返回响应体（去掉信封字段后）。"""
    jl = connect(host, port, timeout=timeout)
    try:
        req_id = clock.tick()
        jl.send({"id": req_id, "lt": req_id, "kind": kind, "payload": payload})
        while True:
            msg = jl.recv()
            if msg is None:
                raise EOFError("对端在响应前关闭连接")
            clock.observe(int(msg.get("lt", 0)))
            if msg.get("id") == req_id:
                return msg
            # 服务端不会主动推送（推送由主台自己发起短连接），忽略杂帧
    finally:
        jl.close()


def ok(**fields: Any) -> dict:
    return {"status": "OK", **fields}


def err(code: str, **fields: Any) -> dict:
    return {"status": "ERROR", "error": code, **fields}


# --------------------------------------------------------------------------- #
# 租约令牌：base64url(payload).hmac_sha256
# --------------------------------------------------------------------------- #
def _b64e(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64d(text: str) -> bytes:
    pad = "=" * (-len(text) % 4)
    return base64.urlsafe_b64decode(text + pad)


def issue_lease_token(secret: bytes, edge_id: str, channel: str,
                      epoch: int, issued_at: int, expire_at: int) -> str:
    body = {"e": edge_id, "c": channel, "ep": epoch, "iat": issued_at, "exp": expire_at}
    body_b = json.dumps(body, separators=(",", ":"), sort_keys=True).encode("utf-8")
    mac = hmac.new(secret, body_b, hashlib.sha256).digest()
    return _b64e(body_b) + "." + _b64e(mac)


def verify_lease_token(secret: bytes, token: str) -> Optional[dict]:
    """校验 HMAC 并还原载荷；失败返回 None。"""
    try:
        body_s, sig_s = token.split(".", 1)
        body_b = _b64d(body_s)
        sig = _b64d(sig_s)
    except (ValueError, TypeError):
        return None
    expect = hmac.new(secret, body_b, hashlib.sha256).digest()
    if not hmac.compare_digest(sig, expect):
        return None
    try:
        return json.loads(body_b.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return None


# --------------------------------------------------------------------------- #
# 分页游标：与拼接摘要版本绑定，撤回后版本变化即失效
# --------------------------------------------------------------------------- #
def make_cursor(channel: str, version: int, offset: int) -> str:
    raw = json.dumps({"c": channel, "v": version, "o": offset},
                     separators=(",", ":"), sort_keys=True).encode("utf-8")
    return _b64e(raw)


def parse_cursor(token: str) -> Optional[dict]:
    try:
        return json.loads(_b64d(token).decode("utf-8"))
    except (ValueError, TypeError, UnicodeDecodeError):
        return None


# --------------------------------------------------------------------------- #
# 多线程 TCP 行帧服务器
# --------------------------------------------------------------------------- #
@dataclass
class ServerConfig:
    host: str
    port: int  # 0 表示由内核分配
    name: str


class LineServer:
    """每连接一个线程的 NDJSON 服务器；handler 返回响应 payload 字典。"""

    def __init__(self, cfg: ServerConfig,
                 handler: Callable[[dict, LamportClock], dict]):
        self.cfg = cfg
        self.handler = handler
        self.clock = LamportClock()
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind((cfg.host, cfg.port))
        self._sock.listen(64)
        self._sock.settimeout(0.08)
        self._closed = False
        import threading
        self._thread = threading.Thread(target=self._loop, name=cfg.name, daemon=True)

    @property
    def port(self) -> int:
        return self._sock.getsockname()[1]

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._closed = True
        try:
            self._sock.close()
        except OSError:
            pass

    def _loop(self) -> None:
        while not self._closed:
            try:
                conn, _ = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                if not self._closed:
                    raise
                return
            import threading
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _serve(self, conn: socket.socket) -> None:
        jl = JL(conn)
        try:
            while not self._closed:
                msg = jl.recv()
                if msg is None:
                    return
                self.clock.observe(int(msg.get("lt", 0)))
                kind = msg.get("kind", "")
                payload = msg.get("payload", {}) or {}
                try:
                    resp_payload = self.handler({"kind": kind, "payload": payload}, self.clock)
                except Exception as exc:  # 进程不能因单个坏请求崩溃
                    resp_payload = err("INTERNAL", detail=repr(exc))
                jl.send({"id": msg.get("id"), "lt": self.clock.tick(),
                         "kind": kind, "payload": resp_payload})
        except (EOFError, OSError, ConnectionError):
            pass
        finally:
            jl.close()
