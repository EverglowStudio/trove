#!/usr/bin/env python3
"""Summarize the same raw search samples across the three engine families."""
import argparse
from collections import defaultdict
import json
import math
from pathlib import Path


def read(path):
    return json.loads(Path(path).read_bytes())


def percentiles(values):
    ordered = sorted(values)
    if not ordered:
        raise ValueError("search sample set is empty")
    return {"samples": len(ordered), "p50_ms": ordered[math.ceil(len(ordered) * .50) - 1],
            "p95_ms": ordered[math.ceil(len(ordered) * .95) - 1]}


def summarize(prepared, hot, cold, expected):
    if prepared["generated_items"] != expected:
        raise ValueError("search corpus has a different number of generated Items")
    documents = prepared["index_size"]["documents"]
    if not expected <= documents <= prepared["graph_items"]:
        raise ValueError("search index does not cover the prepared corpus")
    stats = defaultdict(lambda: {"hot": [], "cold": [], "first_connection": [], "pages": set()})
    for row in hot:
        stats[row["query"]]["hot"].append(row["latency_ms"])
        stats[row["query"]]["pages"].add((row["total"], row["page_digest"]))
    for item in cold:
        row = item["sample"]
        stats[row["query"]]["cold"].append(row["latency_ms"])
        stats[row["query"]]["first_connection"].append(item["opened_and_query_ms"])
        stats[row["query"]]["pages"].add((row["total"], row["page_digest"]))
    if len(stats) != prepared["queries"]:
        raise ValueError("search samples do not cover all query cases")
    for kind in ("hot", "cold"):
        counts = {len(values[kind]) for values in stats.values()}
        if 0 in counts or len(counts) != 1:
            raise ValueError(f"incomplete {kind} search sampling rounds")
    per_query = {}
    for name, values in stats.items():
        if len(values["pages"]) != 1:
            raise ValueError(f"unstable matching count or first page for {name}")
        count, _ = next(iter(values["pages"]))
        per_query[name] = dict(total=count, **{
            kind: percentiles(values[kind]) for kind in ("hot", "cold", "first_connection")})
    total = {kind: percentiles([ms for values in stats.values() for ms in values[kind]])
             for kind in ("hot", "cold", "first_connection")}
    return {"corpus_version": prepared["corpus_version"], "generated_items": expected,
            "seed_ms": prepared["seed_ms"], "rebuild_ms": prepared["rebuild_ms"],
            "index_size": prepared["index_size"], "latency": total, "queries": per_query}


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--sqlite", nargs=3, required=True, metavar=("PREPARED", "HOT", "COLD"))
    cli.add_argument("--postgres", nargs=3, required=True, metavar=("PREPARED", "HOT", "COLD"))
    cli.add_argument("--opfs", required=True)
    cli.add_argument("--environment", required=True, help="JSON with hardware, network and cache conditions")
    cli.add_argument("--rows", type=int, default=1_000_000)
    args = cli.parse_args()
    engines = {}
    for name in ("sqlite", "postgres"):
        prepared, hot, cold = map(read, getattr(args, name))
        engines[name] = summarize(prepared, hot["samples"], cold["samples"], args.rows)
    opfs = read(args.opfs)
    engines["opfs"] = summarize(opfs["prepared"], opfs["hot"], opfs["cold"], args.rows)
    identities = {(result["corpus_version"], result["index_size"]["documents"],
                   tuple(sorted((q, fact["total"]) for q, fact in result["queries"].items())))
                  for result in engines.values()}
    if len(identities) != 1:
        raise ValueError("search corpus or matching counts differ across engines")
    print(json.dumps({"environment": read(args.environment), "backends": engines,
                      "observed_opfs_bytes": opfs["opfs"]["bytes"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
