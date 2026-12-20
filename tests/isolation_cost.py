"""Measure checked foreground calls and job traffic at independent fixed rates."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
import time

from harness import Cluster, check, checked_bench, cli, resources
from mixed import accounting, snapshot
from sensor import vectors


def placement_groups(cpus, placement):
    if placement == "system":
        return {}
    # Keep generator and proxy placement constant when moving the job worker.
    # Equal-sized sets avoid giving one process extra cores in one variant.
    width = len(cpus) // 5
    if not width:
        raise ValueError("pinned runs require at least five allowed Linux CPUs")
    cpus = sorted(cpus)
    roles = ("worker", "job_worker", "proxy", "foreground", "jobs")
    result = {role: cpus[i * width:(i + 1) * width] for i, role in enumerate(roles)}
    if placement == "shared":
        result["job_worker"] = result["worker"]
    return result


def pinned(cpus, launch, *args, **kwargs):
    if not cpus:
        return launch(*args, **kwargs)
    # Linux pid 0 selects only this calling thread. The child inherits its
    # mask at exec, before the runtime can start additional threads.
    previous = os.sched_getaffinity(0)
    try:
        os.sched_setaffinity(0, cpus)
        check(os.sched_getaffinity(0) == set(cpus), "requested CPU set unavailable")
        return launch(*args, **kwargs)
    finally:
        os.sched_setaffinity(0, previous)


def timed_jobs(worker, samples, rate, start):
    limit = 4
    report = cli(worker, "-n", samples, "-rate", rate, "-expect", 43, "-start-at", start,
                 "-preconnect", "-in-flight", limit, "bench-jobs", "background", 42)
    counts = report["outcomes"]
    check(report["output_checked"] and report["scheduled"] == sum(counts.values()) == samples, report)
    check(counts["failed"] == counts["timeout"] == 0 and 0 < counts["ok"] <= report["polls"], report)
    check(report["preconnect"]["attempts"] == limit, report)
    check(report["warmup_connect"]["attempts"] == report["load_connect"]["attempts"] == 0, report)
    calls = report["slowest_calls"]
    check(len(calls) == min(counts["ok"], 8) and calls[0]["round_trip_ns"] == report["time_to_result_ns"]["max"], calls)
    check(all(0 < call["admission_ns"] <= call["round_trip_ns"] and call["polls"] > 0 for call in calls), calls)
    for key in ("p50", "p95", "p99", "p99.9", "max"):
        check(0 < report["admission_ns"][key] <= report["time_to_result_ns"][key], report)
    return report


def writer_delta(before, after):
    results = {}
    for op in ("admission", "completion"):
        start, end = before["writer"][op], after["writer"][op]
        check(start["queue_depth"] == end["queue_depth"] == 0, end)
        counters = {field: end[field] - start[field] for field in end if field != "queue_depth"}
        for stage in ("wait_ns", "work_ns"):
            check(0 <= counters[stage + "_le_1000000"] <= counters[stage + "_le_5000000"]
                  <= counters[stage + "_count"], counters)
        results[op] = counters
    return results


def phase(worker, background, endpoint, via, mode, samples, rate, job_rate, abi, groups, ipc_timing):
    if abi == "i32":
        name, data, expected = "inc", "42", "43"
    else:
        name = "summary"
        _, _, data, expected = next(case for case in vectors() if case[:2] == ("ok", abi))
    processes = {"worker": worker}
    if via == "proxy":
        processes["proxy"] = endpoint
    if background != worker:
        processes["job_worker"] = background
    initial = {role: resources(address)[0] for role, address in processes.items()}
    before = snapshot(worker)
    job_before = before if worker == background else snapshot(background)
    job_samples = (samples * job_rate + rate - 1) // rate
    start = time.time_ns() // 1_000_000 + 750
    with ThreadPoolExecutor(2) as pool:
        if mode != "quiet":
            jobs = pool.submit(pinned, groups.get("jobs"), timed_jobs, background, job_samples, job_rate, start)
        fg = pinned(groups.get("foreground"), checked_bench, endpoint, samples, rate, name, abi, data, expected,
                    start_ms=start, ipc_timing=ipc_timing)
        bg = jobs.result() if mode != "quiet" else None
    after = snapshot(worker)
    accounting(fg, before, after, via)
    check(fg["outcomes"]["ok"] > 0, fg)
    if abi == "raw":
        check("slowest_calls" not in fg and "outside_worker_ns" not in fg, fg)
    else:
        calls = fg["slowest_calls"]
        check(len(calls) == min(fg["outcomes"]["ok"], 8), fg)
        check(calls[0]["round_trip_ns"] == fg["round_trip_ns"]["max"], fg)
        check(0 <= fg["outside_worker_ns"]["max"] <= fg["round_trip_ns"]["max"], fg)
        check(all(0 <= call["index"] < samples and min(call.values()) >= 0 for call in calls), fg)
    if bg:
        job_after = after if worker == background else snapshot(background)
        accounting(bg, job_before, job_after, "direct")
        if "writer" in job_after:
            bg["writer"] = writer_delta(job_before, job_after)
            for operation in bg["writer"].values():
                # The fixed-rate generator also runs one untimed warm-up.
                check(operation["work_ns_count"] == operation["wait_ns_count"] >= bg["outcomes"]["ok"] + 1, bg)
    row = dict(mode=mode, via=via, start_ms=start, foreground=fg, jobs=bg)
    for role, address in processes.items():
        cpu, peak = resources(address)
        row[role + "_cpu_seconds"] = round(cpu - initial[role], 6)
        row[role + "_peak_rss_bytes"] = peak
        if role != "proxy":
            left, right = (before, after) if role == "worker" else (job_before, job_after)
            for kind in ("voluntary", "involuntary"):
                key = "was_process_" + kind + "_context_switches_total"
                row[role + "_" + kind + "_context_switches"] = right[key] - left[key]
    return row


def measure(samples, rate, job_rate, storage, mode, routes, abis, placement="system", ipc_timing=False):
    groups = placement_groups(os.sched_getaffinity(0) if placement != "system" else (), placement)
    with Cluster() as cluster:
        def start(name, functions, role):
            cfg = dict(functions=functions)
            if storage == "sqlite":
                directory = cluster.path.resolve() / name
                directory.mkdir(mode=0o700)
                cfg.update(storage=dict(directory=str(directory)))
            return pinned(groups.get(role), cluster.start, name, cfg)

        inc = {"name": "inc", "module": "target/increment.wasm", "class": "best_effort"}
        functions = [inc]
        if any(abi != "i32" for abi in abis):
            functions.append(dict(inc, name="summary", module="target/sensor-summary.wasm"))
        job = dict(inc, name="background")
        if mode != "separate":
            functions.append(job)
        worker = start("latency", functions, "worker")
        background = start("batch", [job], "job_worker") if mode == "separate" else worker
        if mode != "quiet":
            # Make every timed submission use the steady-state eviction path.
            warm = pinned(groups.get("jobs"), cli, background, "-n", 1024, "-expect", 43, "bench-jobs", "background", 42)
            check(warm["samples"] == 1024 and warm["output_checked"], warm)
        for route in routes:
            endpoint = worker if route == "direct" else pinned(groups.get("proxy"), cluster.router, worker)
            for abi in abis:
                report = phase(worker, background, endpoint, route, mode, samples, rate, job_rate, abi, groups, ipc_timing)
                if report["jobs"]:
                    check(("writer" in report["jobs"]) == (storage == "sqlite"), report)
                print(json.dumps(dict(report, storage=storage, placement=placement, cpu_sets=groups)), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", type=int, default=10000)
    parser.add_argument("--rate", type=int, default=3000)
    parser.add_argument("--job-rate", type=int, default=1000)
    parser.add_argument("--storage", nargs="+", choices=["memory", "sqlite"], default=["memory", "sqlite"])
    parser.add_argument("--mode", nargs="+", choices=["quiet", "same", "separate"],
                        default=["quiet", "same", "separate"])
    parser.add_argument("--routes", nargs="+", choices=["direct", "proxy"], default=["direct", "proxy"])
    parser.add_argument("--abis", nargs="+", choices=["i32", "wit", "raw"], default=["i32"])
    parser.add_argument("--ipc-timing", action="store_true", help="measure native foreground client IPC stages")
    parser.add_argument("--placement", nargs="+", choices=["system", "shared", "split"], default=["system"],
                        help="Linux CPU placement for the two workers. Split affects only separate mode.")
    args = parser.parse_args()
    if not all(1 <= v <= 1000000 for v in (args.rate, args.job_rate, args.samples)):
        parser.error("rates and samples must be in 1..1000000")
    if args.samples * args.job_rate > args.rate * 1000000:
        parser.error("over one million scheduled jobs")
    if any(p != "system" for p in args.placement):
        if not hasattr(os, "sched_setaffinity") or len(os.sched_getaffinity(0)) < 5:
            parser.error("shared and split placement require at least five allowed Linux CPUs")
    for store in args.storage:
        for mode in args.mode:
            for placement in args.placement:
                measure(args.samples, args.rate, args.job_rate, store, mode, args.routes, args.abis, placement, args.ipc_timing)
