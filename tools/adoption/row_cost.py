#!/usr/bin/env python3
"""Run paired release trials through the old full wire and the current row wire."""
import argparse
import json
import math
import os
from pathlib import Path
import re
import statistics
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
TEST = "ui::rows::tests::cost::paired_row_cost"
CASES = ("initial", "single", "reverse", "reset")


def build(justfile):
    command = ["just", "--justfile", str(justfile.resolve()), "cached-cargo",
               "test", "--locked", "--release", "--lib", "-p", "trove-ffi",
               "--no-run", "--message-format=json-render-diagnostics"]
    result = subprocess.run(command, cwd=ROOT, check=True, text=True, stdout=subprocess.PIPE,
                            env=dict(os.environ, CARGO_INCREMENTAL="0", CARGO_BUILD_JOBS="2"))
    matches = []
    for line in result.stdout.splitlines():
        if not line.startswith("{"):
            continue
        record = json.loads(line)
        if (record.get("reason") == "compiler-artifact" and record.get("executable")
                and record["target"]["name"] == "trove_ffi" and record["profile"]["test"]):
            matches.append(record["executable"])
    if len(matches) != 1:
        raise RuntimeError(f"expected one trove-ffi test executable, got {matches}")
    return matches[0]


def distribution(values):
    ordered = sorted(values)
    return {"min": ordered[0], "max": ordered[-1], "p50": statistics.median(ordered),
            "p95": ordered[math.ceil(.95 * len(values)) - 1], "sd": statistics.pstdev(values)}


def measure(binary, side, layout, size, samples, warmup):
    cmd = [binary, TEST, "--exact", "--ignored", "--nocapture", "--test-threads=1"]
    if sys.platform == "darwin":
        cmd = ["/usr/bin/time", "-l", *cmd]
    elif sys.platform.startswith("linux") and Path("/usr/bin/time").exists():
        cmd = ["/usr/bin/time", "-v", *cmd]
    env = dict(os.environ, LC_ALL="C", ROW_SIDE=side, ROW_LAYOUT=layout, ROW_SIZE=str(size),
               ROW_SAMPLES=str(samples), ROW_WARMUP=str(warmup))
    result = subprocess.run(cmd, cwd=ROOT, text=True, env=env, capture_output=True)
    if result.returncode:
        raise RuntimeError(result.stdout + result.stderr)
    mac = re.search(r"(\d+)\s+maximum resident set size", result.stderr)
    linux = re.search(r"Maximum resident set size \(kbytes\):\s*(\d+)", result.stderr)
    peak = int(mac[1]) if mac else int(linux[1]) * 1024 if linux else None
    raw = {case: [] for case in CASES}
    for line in result.stdout.splitlines():
        if "ROW_COST " in line:
            case, row = line.split("ROW_COST ", 1)[1].split(" ", 1)
            raw[case].append({key: int(val) for key, val in re.findall(r"(\w+)=(\d+)", row)})
    metrics = {}
    for case, rows in raw.items():
        if len(rows) != samples or any("wire_bytes" not in row for row in rows):
            raise RuntimeError(f"missing rows for {case}: {result.stdout[:200]}")
        metrics[case] = {k: distribution([row[k] for row in rows]) for k in rows[0]}
    return raw, metrics, peak


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("output", type=Path)
    source = p.add_mutually_exclusive_group(required=True)
    source.add_argument("--justfile", type=Path)
    source.add_argument("--binary", type=Path, help="existing release trove-ffi unit test executable")
    p.add_argument("--samples", type=int, default=20)
    p.add_argument("--warmup", type=int, default=3)
    p.add_argument("--pairs", type=int, default=3)
    args = p.parse_args()
    if args.pairs < 3 or args.samples < 1 or args.warmup < 1:
        p.error("need at least three pairs, positive samples and positive warmup")
    binary = str(args.binary.resolve(strict=True)) if args.binary else build(args.justfile)
    args.output.mkdir(parents=True, exist_ok=False)
    rev = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    metadata = dict(revision=rev, binary=binary, full_wire="e229ec87",
                    rustc=subprocess.check_output(["rustc", "-Vv"], cwd=ROOT, text=True))
    (args.output / "source.json").write_text(json.dumps(metadata, indent=2))
    summaries = []
    for pair in range(1, args.pairs + 1):
        for layout in ("view", "activity"):
            for size in (10, 1000, 10000):
                reference = None
                for side in (("old", "new") if pair % 2 else ("new", "old")):
                    raw, metrics, peak = measure(binary, side, layout, size, args.samples, args.warmup)
                    sizes = [metrics[case]["full_json_bytes"] for case in CASES]
                    if reference is not None and sizes != reference:
                        raise RuntimeError("different input sizes in pair")
                    reference = sizes
                    summary = dict(pair=pair, layout=layout, size=size, side=side, warmup=args.warmup,
                                   samples=args.samples, peak_rss_bytes=peak, metrics=metrics)
                    path = args.output / f"{pair}-{layout}-{size}-{side}.json"
                    path.write_text(json.dumps(dict(summary, raw=raw)))
                    summaries.append(summary)
                    print(path, flush=True)
    (args.output / "summary.json").write_text(json.dumps(summaries, indent=2))


if __name__ == "__main__":
    main()
