"""Run independent, synchronized streams against one worker and check admission accounting."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import re
import time

from harness import Cluster, check, checked_bench, cli, resources
from sensor import vectors


def workloads():
    _, _, batch, summary = vectors()[0]
    _, _, reversed_batch, error = vectors()[-1]
    return [
        ("inc", "i32", "41", "42"),
        ("upper", "bytes", "abcd" * 256, "ABCD" * 256),
        ("json", "wit", batch, summary),
        ("pack", "raw", reversed_batch, error),
        ("slow", "i32", "7", "7"),
    ]


def functions():
    specs = [{"name": name, "module": f"target/{module}.wasm", "class": "best_effort"}
             for name, module in [("inc", "increment"), ("upper", "upper"), ("json", "sensor-summary"),
                                  ("pack", "sensor-summary"), ("update", "increment")]]
    specs.append({"name": "slow", "module": "target/work.wasm", "class": "rt",
                  "deadline_us": 1000, "fuel": 3000000})
    return specs


def snapshot(worker):
    # A scrape takes time, especially when it opens a new IPC endpoint.
    # Retain both bounds rather than pretending all counters are simultaneous.
    start = time.time_ns()
    lines = cli(worker, "metrics").splitlines()
    result = dict(start_ns=start, end_ns=time.time_ns(), functions={})
    for line in lines:
        metric, _, labels = line.partition("{")
        if metric in ("was_process_voluntary_context_switches_total",
                      "was_process_involuntary_context_switches_total"):
            result[metric] = int(line.split()[-1])
        if metric.startswith("was_job_writer_"):
            op = re.search('operation="([^"]+)"', labels).group(1)
            field = metric.removeprefix("was_job_writer_")
            if field.endswith("_bucket"):
                bound = re.search('le="([^"]+)"', labels).group(1)
                if bound not in ("1000000", "5000000"):
                    continue
                field = field.removesuffix("_bucket") + "_le_" + bound
            result.setdefault("writer", {}).setdefault(op, {})[field] = int(line.split()[-1])
        if metric in ("was_queue_depth", "was_queue_capacity", "was_invocations_total",
                      "was_rejected_total", "was_reset_failures_total", "was_traps_total"):
            name = re.search('function="([^"]+)"', labels).group(1)
            result["functions"].setdefault(name, {})[metric] = int(line.split()[-1])
    return result


def accounting(row, before, after, via):
    name = row["function"]
    old, new = (sample["functions"][name] for sample in (before, after))
    counts = row["outcomes"]
    # One successful warm-up per stream, including during saturation.
    check(new["was_invocations_total"] - old["was_invocations_total"] == counts["ok"] + 1, row)
    refused = new["was_rejected_total"] - old["was_rejected_total"]
    check(0 <= refused <= counts["rejected"], row)
    check(via == "proxy" or refused == counts["rejected"], row)
    check(new["was_queue_depth"] == 0 and new["was_queue_capacity"] == (1 if name == "slow" else 32), new)
    check(new["was_reset_failures_total"] == new["was_traps_total"] == 0, new)
    row.update(worker_rejected=refused, proxy_rejected=counts["rejected"]-refused)


def phase(worker, endpoint, via, label, n, rate, interval, ipc_timing, budget_us):
    streams = workloads()
    processes = {"worker": worker}
    if via == "proxy":
        processes["proxy"] = endpoint
    initial = {role: resources(address)[0] for role, address in processes.items()}
    before = snapshot(worker)
    start_ms = time.time_ns() // 1_000_000 + 1000
    origin = time.monotonic_ns() + start_ms * 1_000_000 - time.time_ns()
    continuous = label == "continuous"
    report = dict(via=via, phase=label, start_ms=start_ms, samples_per_stream=n, rate_per_stream=rate)
    if continuous:
        report.update(burst_rate_per_stream=30000, samples_per_stream=3*n, samples_per_phase=n)
    # Every generator finishes setup and its warm-up before the common
    # start. Only the Go clients schedule calls. Python controls deployments.
    with ThreadPoolExecutor(len(streams)) as pool:
        futures = [pool.submit(checked_bench, endpoint, n, rate, *args, start_ms=start_ms, limit=4,
                               burst_rate=30000 if continuous else None, ipc_timing=ipc_timing,
                               budget_us=budget_us)
                   for args in streams]
        if label == "steady" or continuous:
            time.sleep(max(0, (origin - time.monotonic_ns())/1e9 + n/(2*rate)))
            start = time.monotonic_ns()
            report["deployment_offset_ns"] = start - origin
            changed = cli(worker, "deploy", "update", "target/square.wasm")
            report["deployment_ns"] = time.monotonic_ns() - start
            check(changed["status"] == "updated", changed)
            check(cli(worker, "invoke", "update", 3)["output"] == 9, "live replacement failed")
        if (label == "burst" or continuous) and interval:
            time.sleep(max(0, (origin - time.monotonic_ns())/1e9 + (n/rate if continuous else 0)))
            samples = []
            while not all(job.done() for job in futures):
                samples.append(snapshot(worker))
                time.sleep(interval/1000)
            report["timeline"] = samples
        rows = [job.result() for job in futures]
    after = snapshot(worker)
    for row in rows:
        accounting(row, before, after, via)
        if continuous:
            check(row["phases"][0]["outcomes"]["ok"] > 0 and row["phases"][2]["outcomes"]["ok"] > 0, row)
        elif label != "burst":
            check(row["outcomes"]["ok"] > 0, row)
    for role, address in processes.items():
        cpu, peak = resources(address)
        report[role + "_cpu_seconds"] = round(cpu - initial[role], 6)
        report[role + "_peak_rss_bytes"] = peak
    report["workloads"] = rows
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", type=int, default=10000)
    parser.add_argument("--rate", type=int, default=0, help="steady arrivals per stream (default 1000)")
    parser.add_argument("--sample-ms", type=int, default=0, help="optional burst scrape interval")
    parser.add_argument("--continuous", action="store_true", help="keep generators and outstanding calls across all phases")
    parser.add_argument("--ipc-timing", action="store_true", help="measure native client send and wait time")
    parser.add_argument("--budget-us", type=int, help="score arrivals against a fixed latency limit in microseconds")
    args = parser.parse_args()
    rate = args.rate or 1000
    if args.budget_us is not None and not 1 <= args.budget_us <= (2**63 - 1) // 1000:
        parser.error("--budget-us must be positive and fit in signed nanoseconds")
    if not 1 <= rate < 30000 or not 1 <= args.samples <= 1000000 or args.sample_ms < 0:
        parser.error("use 1..29999 steady calls/s, 1..1000000 samples and nonnegative sample-ms")
    for via in ("direct", "proxy"):
        with Cluster() as cluster:
            worker = cluster.start("mix", {"functions": functions()})
            endpoint = worker if via == "direct" else cluster.start("router", {
                "nodes": [{"address": worker, "capacity": 8}]})
            phases = [("continuous", rate)] if args.continuous else [("steady", rate), ("burst", 30000), ("recovery", rate)]
            for label, offered in phases:
                report = phase(worker, endpoint, via, label, args.samples, offered, args.sample_ms,
                               args.ipc_timing, args.budget_us)
                print(json.dumps(report), flush=True)
            check(cli(endpoint, "invoke", "inc", 41)["output"] == 42, "failed to recover")


if __name__ == "__main__":
    main()
