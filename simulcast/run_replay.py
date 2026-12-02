#!/usr/bin/env python3
"""一键运行全部场景，可指定重复次数验证可重放性。

用法：
  python3 run_replay.py                # 每个场景跑 2 遍
  python3 run_replay.py --repeat 5     # 每个场景跑 5 遍
每次运行使用独立的 run 目录；断言数与结果必须逐次一致。
"""

import argparse
import glob
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from sim.runner import Harness  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--repeat", type=int, default=2)
    ap.add_argument("--base-dir", default="/tmp/simulcast-runs")
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--tick-delay", type=float, default=0.0)
    args = ap.parse_args()

    scenarios = sorted(glob.glob(os.path.join(
        os.path.dirname(__file__), "scenarios", "*.json")))
    if not scenarios:
        print("未找到场景文件", file=sys.stderr)
        return 2

    overall_ok = True
    for sc in scenarios:
        name = os.path.splitext(os.path.basename(sc))[0]
        fingerprints = []
        for i in range(args.repeat):
            run_dir = os.path.join(args.base_dir, f"{name}.run{i}")
            h = Harness(sc, run_dir, verbose=not args.quiet,
                        tick_delay=args.tick_delay)
            ok = h.run()
            fp = (h.passed, h.failed)
            fingerprints.append(fp)
            status = "PASS" if ok else "FAIL"
            print(f"[{status}] {name} 第{i + 1}次: 通过 {h.passed} / 失败 {h.failed} "
                  f"日志 {run_dir}/events.log")
            overall_ok &= ok
        if len(set(fingerprints)) != 1:
            overall_ok = False
            print(f"[NON-DETERMINISTIC] {name} 各次断言结果不一致: {fingerprints}",
                  file=sys.stderr)
        else:
            print(f"[REPLAY-STABLE] {name} {args.repeat} 次结果一致 {fingerprints[0]}")
        print("-" * 72)

    print("全部通过且可重放" if overall_ok else "存在失败或不可重放")
    return 0 if overall_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
