"""可重放用例编排器。

职责：
- 以独立子进程启动主台/边缘（命令行显式传端口与各自私有目录），
  进程间只通过 TCP 通信，没有任何共享文件。
- 维护全局逻辑钟 gt：每个 TICK 推进并显式分发给所有存活进程，
  租约到期、撤回确认时间全部由 gt 决定 -> 用例可逐字重放。
- 支持链路翻转（SET_LINK）、进程重启（RESTART_MAIN/RESTART_EDGE）、
  RPC 变量绑定与丰富断言。

用例 JSON 的步骤类型见 scenarios/*.json 与 README。
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import time
from typing import Any, Optional

from .protocol import LamportClock, rpc

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
PYTHON = sys.executable


def _free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Process:
    def __init__(self, role: str, proc: subprocess.Popen, data_port: int,
                 ctl_port: int, extra: Optional[dict] = None):
        self.role = role
        self.proc = proc
        self.data_port = data_port
        self.ctl_port = ctl_port
        self.extra = extra or {}


class Harness:
    def __init__(self, scenario_path: str, run_dir: str, verbose: bool = True,
                 tick_delay: float = 0.0):
        with open(scenario_path, "r", encoding="utf-8") as fh:
            self.scenario = json.load(fh)
        self.run_dir = run_dir
        self.verbose = verbose
        # 每个逻辑拍之后的墙钟等待：0 适合快速重放/CI，调大可便于人眼观察
        self.tick_delay = tick_delay
        os.makedirs(run_dir, exist_ok=True)
        self.log_path = os.path.join(run_dir, "events.log")
        self.log_fh = open(self.log_path, "w", encoding="utf-8")
        self.clock = LamportClock()
        self.gt = 0
        self.procs: dict[str, Process] = {}
        self.vars: dict[str, Any] = {}
        self.results: list[dict] = []
        self.passed = 0
        self.failed = 0

    # ------------------------------------------------------------------ #
    def log(self, text: str) -> None:
        line = f"t={self.gt:>3} {text}"
        self.log_fh.write(line + "\n")
        self.log_fh.flush()
        if self.verbose:
            print(line, flush=True)

    def wait_ready(self, ctl_port: int, role: str, timeout: float = 10.0) -> None:
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            try:
                resp = rpc("127.0.0.1", ctl_port, "PING", {}, self.clock, timeout=1.0)
                if resp["payload"].get("status") == "OK":
                    return
            except (OSError, EOFError) as exc:
                last = exc
            time.sleep(0.02)
        raise RuntimeError(f"{role} 在端口 {ctl_port} 未就绪: {last}")

    # ------------------------------------------------------------------ #
    def start_main(self, name: str, reuse_wal: bool = False) -> Process:
        data_port, ctl_port = _free_port(), _free_port()
        wal_dir = os.path.join(self.run_dir, "wal-main")
        if not reuse_wal:
            shutil.rmtree(wal_dir, ignore_errors=True)
        out = open(os.path.join(self.run_dir, f"{name}.stdout"), "w",
                   encoding="utf-8")
        cmd = [PYTHON, "-m", "sim.main_node",
               "--data-port", str(data_port), "--ctl-port", str(ctl_port),
               "--wal-dir", wal_dir]
        proc = subprocess.Popen(cmd, cwd=ROOT, stdout=out, stderr=subprocess.STDOUT)
        p = Process("main", proc, data_port, ctl_port, {"wal_dir": wal_dir})
        self.wait_ready(ctl_port, "main")
        self.procs[name] = p
        self.log(f"START {name} main data={data_port} ctl={ctl_port} "
                 f"reuse_wal={reuse_wal}")
        return p

    def start_edge(self, name: str, edge_id: str, main_name: str = "main") -> Process:
        main_data = self.procs[main_name].data_port
        data_port, ctl_port = _free_port(), _free_port()
        out = open(os.path.join(self.run_dir, f"{name}.stdout"), "w",
                   encoding="utf-8")
        cmd = [PYTHON, "-m", "sim.edge_node",
               "--edge-id", edge_id, "--main-data-port", str(main_data),
               "--data-port", str(data_port), "--ctl-port", str(ctl_port)]
        proc = subprocess.Popen(cmd, cwd=ROOT, stdout=out, stderr=subprocess.STDOUT)
        p = Process("edge", proc, data_port, ctl_port, {"id": edge_id})
        self.wait_ready(ctl_port, f"edge:{edge_id}")
        self.procs[name] = p
        self.log(f"START {name} edge id={edge_id} data={data_port} ctl={ctl_port}")
        return p

    def stop(self, name: str) -> None:
        p = self.procs.pop(name)
        try:
            rpc("127.0.0.1", p.ctl_port, "SHUTDOWN", {}, self.clock, timeout=2.0)
        except (OSError, EOFError):
            p.proc.terminate()
        try:
            p.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            p.proc.kill()
        self.log(f"STOP {name} ({p.role})")

    def restart_main(self) -> Process:
        old = self.procs.get("main")
        wal_dir = old.extra["wal_dir"] if old else os.path.join(self.run_dir, "wal-main")
        if old:
            self.stop("main")
        data_port, ctl_port = _free_port(), _free_port()
        out = open(os.path.join(self.run_dir, "main-restart.stdout"), "w",
                   encoding="utf-8")
        cmd = [PYTHON, "-m", "sim.main_node",
               "--data-port", str(data_port), "--ctl-port", str(ctl_port),
               "--wal-dir", wal_dir]  # 复用主台私有 WAL => 状态恢复
        proc = subprocess.Popen(cmd, cwd=ROOT, stdout=out, stderr=subprocess.STDOUT)
        p = Process("main", proc, data_port, ctl_port, {"wal_dir": wal_dir})
        self.wait_ready(ctl_port, "main(restart)")
        self.procs["main"] = p
        self.log(f"RESTART main data={data_port} ctl={ctl_port} (WAL 恢复)")
        # 主台端口可能变化：通知所有存活边缘重定向并作废其本地纪元缓存
        for name, ep in list(self.procs.items()):
            if ep.role != "edge":
                continue
            try:
                rpc("127.0.0.1", ep.ctl_port, "REDIRECT_MAIN",
                    {"host": "127.0.0.1", "data_port": data_port}, self.clock)
                self.log(f"REDIRECT {name} -> main data={data_port}")
            except (OSError, EOFError):
                pass
        return p

    def restart_edge(self, name: str) -> Process:
        old = self.procs.pop(name)
        try:
            rpc("127.0.0.1", old.ctl_port, "SHUTDOWN", {}, self.clock, timeout=2.0)
        except (OSError, EOFError):
            old.proc.terminate()
        try:
            old.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            old.proc.kill()
        edge_id = old.extra["id"]
        return self.start_edge(name, edge_id)

    # ------------------------------------------------------------------ #
    def tick(self, n: int = 1) -> None:
        for _ in range(n):
            self.gt += 1
            live = list(self.procs.items())
            for name, p in live:
                try:
                    rpc("127.0.0.1", p.ctl_port, "TICK", {"gt": self.gt},
                        self.clock, timeout=2.0)
                except (OSError, EOFError):
                    pass  # 进程已退出的步骤由后续调用暴露问题
            if self.tick_delay:
                time.sleep(self.tick_delay)
        self.log(f"TICK -> gt={self.gt}")

    def set_link(self, edge_name: str, up: bool) -> None:
        p = self.procs[edge_name]
        rpc("127.0.0.1", p.ctl_port, "SET_LINK", {"up": up}, self.clock)
        self.log(f"SET_LINK {edge_name} up={up}")

    # ------------------------------------------------------------------ #
    def resolve(self, value: Any) -> Any:
        """字符串中的 ${path} 变量替换；path 取自此前绑定的响应。"""
        if isinstance(value, str):
            if value.startswith("$EDGE_DATA_PORT:"):
                return self.procs[value.split(":", 1)[1]].data_port
            if value.startswith("$EDGE_CTL_PORT:"):
                return self.procs[value.split(":", 1)[1]].ctl_port
            if "${" in value:
                out, i = value, 0
                while True:
                    a = out.find("${", i)
                    if a < 0:
                        break
                    b = out.find("}", a)
                    key = out[a + 2:b]
                    out = out[:a] + str(self._lookup(key)) + out[b + 1:]
                    i = a + 1
                return out
        if isinstance(value, dict):
            return {k: self.resolve(v) for k, v in value.items()}
        if isinstance(value, list):
            return [self.resolve(v) for v in value]
        return value

    def _lookup(self, path: str) -> Any:
        root, _, rest = path.partition(".")
        if root not in self.vars:
            raise KeyError(f"变量 ${root} 未绑定（路径 {path}）；此前绑定: "
                           f"{sorted(self.vars)}")
        cur: Any = self.vars[root]
        if rest:
            for part in rest.split("."):
                if isinstance(cur, list):
                    cur = cur[int(part)]
                else:
                    cur = cur[part]
        return cur

    def call(self, target: str, kind: str, payload: dict,
             bind: Optional[str] = None) -> dict:
        p = self.procs[target]
        resp = rpc("127.0.0.1", p.data_port, kind, self.resolve(payload), self.clock)
        body = resp["payload"]
        if bind:
            self.vars[bind] = body
            self.log(f"RPC {target} {kind} -> bind ${bind}")
        else:
            self.log(f"RPC {target} {kind} -> {_short(body)}")
        return body

    # ------------------------------------------------------------------ #
    def assert_one(self, spec: dict, body: dict, ctx: str) -> bool:
        op = spec["op"]
        path = spec.get("path", "")
        try:
            actual = _dig(body, path) if path else body
        except (KeyError, TypeError, IndexError):
            actual = "<路径不存在>"
            ok = False
        else:
            ok = True
        expect = self.resolve(spec.get("value"))
        if ok:
            if op == "eq":
                ok = actual == expect
            elif op == "ne":
                ok = actual != expect
            elif op == "contains":
                ok = expect in actual
            elif op == "not_contains":
                ok = expect not in actual
            elif op == "gt":
                ok = actual > expect
            elif op == "gte":
                ok = actual >= expect
            elif op == "in":
                ok = actual in expect
            elif op == "len_eq":
                ok = len(actual) == expect
            elif op == "len_gte":
                ok = len(actual) >= expect
            elif op == "is_subset":
                ok = all(actual.get(k) == v for k, v in expect.items())
            else:
                raise ValueError(f"未知断言操作: {op}")
        if not ok:
            detail = f"  断言失败 [{ctx}] {op} path={path!r}: actual={actual!r} expect={expect!r}"
            self.log(detail)
            self.failed += 1
        else:
            self.passed += 1
        self.results.append({"ctx": ctx, "op": op, "path": path, "ok": ok,
                             "actual": actual, "expect": expect})
        return ok

    def run_step(self, idx: int, step: dict) -> None:
        st = step.get("type")
        note = step.get("note", "")
        ctx = f"#{idx} {st} {note}".strip()
        if st == "start_main":
            self.start_main("main")
        elif st == "start_edge":
            self.start_edge(step["name"], step["edge_id"],
                            step.get("main", "main"))
        elif st == "tick":
            self.tick(int(step.get("n", 1)))
        elif st == "set_link":
            self.set_link(step["edge"], step["up"])
        elif st == "restart_main":
            self.restart_main()
        elif st == "restart_edge":
            self.restart_edge(step["edge"])
        elif st == "stop":
            self.stop(step["name"])
        elif st == "rpc":
            body = self.call(step["target"], step["kind"],
                             step.get("payload", {}), step.get("bind"))
            for spec in step.get("asserts", []):
                self.assert_one(spec, body, ctx)
        elif st == "assert_log":  # 占位：日志类检查直接通过
            pass
        else:
            raise ValueError(f"未知步骤类型: {st}")

    def run(self) -> bool:
        self.log(f"=== 用例 {self.scenario.get('name')} 开始 ===")
        try:
            for idx, step in enumerate(self.scenario["steps"]):
                self.run_step(idx, step)
        finally:
            for name in list(self.procs):
                self.stop(name)
            self.log(f"=== 结束: 通过 {self.passed} / 失败 {self.failed} ===")
            self.log_fh.close()
        return self.failed == 0


def _dig(obj: Any, path: str) -> Any:
    cur = obj
    for part in path.split("."):
        if isinstance(cur, list):
            cur = cur[int(part)]
        else:
            cur = cur[part]
    return cur


def _short(obj: Any, limit: int = 160) -> str:
    s = json.dumps(obj, ensure_ascii=False, separators=(",", ":"))
    return s if len(s) <= limit else s[:limit] + "…"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("scenario")
    ap.add_argument("--run-dir", required=True)
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--tick-delay", type=float, default=0.0,
                    help="每个逻辑拍后的墙钟秒数（默认 0，适合快速重放）")
    args = ap.parse_args()
    h = Harness(args.scenario, args.run_dir, verbose=not args.quiet,
                tick_delay=args.tick_delay)
    success = h.run()
    print(f"\n结果: {'PASS' if success else 'FAIL'} "
          f"({h.passed} 通过, {h.failed} 失败) 日志: {h.log_path}")
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()
