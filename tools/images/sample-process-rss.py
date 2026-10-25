#!/usr/bin/env python3
"""Sample the actual Apple app process while the host executes the media fixture scenarios."""
import argparse
import csv
import subprocess
import time
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description="采集真实 Apple 宿主进程 RSS；不启动构建或模拟解码。")
    parser.add_argument("--pid", required=True, type=int, help="正在运行的宿主 PID")
    parser.add_argument("--output", required=True, type=Path, help=".artifacts 下的 CSV 输出")
    parser.add_argument("--seconds", type=float, default=30, help="采样秒数，默认 30")
    args = parser.parse_args()
    if args.pid <= 0 or not 0 < args.seconds <= 600:
        parser.error("PID 必须为正数，采样时长须在 0–600 秒之间")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    start = time.monotonic()
    with args.output.open("w", newline="", encoding="utf-8") as target:
        rows = csv.writer(target)
        rows.writerow(["elapsed_seconds", "pid", "resident_bytes", "scope"])
        while time.monotonic() - start < args.seconds:
            result = subprocess.run(["ps", "-o", "rss=", "-p", str(args.pid)],
                                    check=True, capture_output=True, text=True)
            rows.writerow([f"{time.monotonic() - start:.6f}", args.pid,
                           int(result.stdout.strip()) * 1024, "whole_app_process_not_decoder_only"])
            target.flush()
            time.sleep(0.1)


if __name__ == "__main__":
    main()
