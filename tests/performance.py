"""Validate benchmark output and compare alternating base/candidate runs."""
import argparse
import json
import math
import os
from pathlib import Path
import platform
import statistics
import subprocess
import sys

LOCAL = ("direct_a", "direct_b", "scheduler", "lease")
NETWORK = ("direct_remote", "scheduler_to_remote")
SENSOR = tuple(f"{via}/{encoding}/{case}" for via in ("direct", "proxy")
               for encoding in ("json", "msgpack") for case in ("ok", "wide", "err"))


def validate(text, routes, samples, budget=0):
    rows = [json.loads(line) for line in text.splitlines() if line.strip()]
    if len(rows) != len(routes):
        raise ValueError(f"expected {len(routes)} routes, found {len(rows)}")
    output = {}
    for route, row in zip(routes, rows):
        keys = ["round_trip_ns", "worker_elapsed_ns", "execution_ns"]
        if routes == SENSOR:
            via, encoding, case = route.split("/")
            if (row["via"], row["encoding"], row["case"]) != (via, encoding, case):
                raise ValueError(f"unexpected structured workload for {route}")
            if row["output_checked"] is not True or row["abi"] != ("raw" if encoding == "msgpack" else "wit"):
                raise ValueError(f"unchecked or mismatched output for {route}")
            for field in ("input_bytes", "output_bytes"):
                if type(row[field]) is not int or row[field] < 1:
                    raise ValueError(f"invalid {field} for {route}")
            if encoding == "msgpack":
                if any(key in row for key in keys[1:]):
                    raise ValueError("binary replies carry no worker timings")
                keys = keys[:1]
        # Older integer reports emitted direct calls in order without via.
        elif row.get("via", route if route in LOCAL[:2] else None) != route:
            raise ValueError(f"unexpected route for {route}")
        if row["function"] != ("summary" if routes == SENSOR else "inc") or row["samples"] != samples:
            raise ValueError(f"invalid samples for {route}")
        for key in keys:
            values = [row[key][p] for p in ("p50", "p95", "p99", "p99.9", "max")]
            if any(type(x) not in (int, float) or not math.isfinite(x) or x < 0 for x in values):
                raise ValueError(f"invalid {key} for {route}")
            if values != sorted(values):
                raise ValueError(f"unsorted {key} for {route}")
        timing = row["round_trip_ns"]
        if timing["p50"] <= 0 or budget and timing["p99"] > budget:
            raise ValueError(f"{route} timing outside budget")
        output[route] = timing
    return output


def compare(before, after):
    """Flag only repeated slowdowns above both observed variation and a floor."""
    base, candidate = map(statistics.median, (before, after))
    change = candidate / base - 1
    spread = max((max(values) - min(values)) / statistics.median(values)
                 for values in (before, after))
    if spread > 0.25:
        status = "inconclusive"
    elif change > max(0.10, spread) and all(y > x for x, y in zip(before, after)):
        status = "regression"
    elif change > 0.10:
        status = "inconclusive"
    else:
        status = "no warning"
    return base, candidate, change, status


def compare_builds(reference, samples, output):
    output.mkdir(parents=True, exist_ok=True)
    (output / "environment.txt").write_text(f"{platform.platform()} {platform.machine()} {os.cpu_count()} CPUs\n")
    for target, routes in [("perf", LOCAL), ("docker-perf", NETWORK), ("perf-sensor", SENSOR)]:
        builds = [("base", reference), ("candidate", Path.cwd())]
        runs = {label: [] for label, _ in builds}
        for i in range(3):
            for label, root in builds:
                text = subprocess.check_output(["make", "-s", target, "RATE=0", f"SAMPLES={samples}"],
                                               cwd=root, text=True, timeout=1200)
                (output / f"{label}-{target}-{i}.jsonl").write_text(text)
                runs[label].append(validate(text, routes, samples))
            builds.reverse()
        for route in routes:
            for percentile in ("p50", "p99"):
                base, candidate, delta, status = compare(*(
                    [run[route][percentile] for run in series] for series in runs.values()))
                print(f"| {route} | {percentile} | {base/1000:.1f} | {candidate/1000:.1f} | {delta:+.1%} | {status} |")
                if status != "no warning":
                    print(f"::warning::{route} {percentile} {status} ({delta:+.1%})", file=sys.stderr)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--samples", type=int, required=True)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--reference", type=Path)
    mode.add_argument("--local", type=Path)
    mode.add_argument("--network", type=Path)
    mode.add_argument("--sensor", type=Path)
    parser.add_argument("--budget-ns", type=int, default=0)
    args = parser.parse_args()
    if args.samples < 1 or args.budget_ns < 0:
        parser.error("samples must be positive and budget nonnegative")
    if args.reference:
        print("### Warm invocation latency (µs)\n\n| Route | Percentile | Base | PR | Change | Result |")
        print("|---|---|---:|---:|---:|---|")
        compare_builds(args.reference, args.samples, Path("target/comparison"))
    else:
        validate((args.local or args.network or args.sensor).read_text(),
                 LOCAL if args.local else NETWORK if args.network else SENSOR, args.samples, args.budget_ns)
