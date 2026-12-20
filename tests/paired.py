"""Alternate two release builds with identical guests, verifiers and CPU placement."""
import argparse
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import tempfile
import time

from harness import Cluster, check, cli


def prepare(root, path, build, cpus):
    target = path / "target"
    (target / "release").mkdir(parents=True)
    (path / "examples").symlink_to(root / "examples")
    for guest in (root / "target").glob("*.wasm"):
        (target / guest.name).symlink_to(guest)
    for i, binary in enumerate(("was", "was-scheduler", "release/was-node")):
        dest = target / binary
        source = (build / binary).resolve(strict=True)
        if not cpus:
            dest.symlink_to(source)
            continue
        # Apply affinity before Go, Tokio or Wasmtime starts any threads.
        # The integer suite has a second worker in examples/b.json.
        script = f"#!/bin/sh\ncpus={shlex.quote(cpus[i])}\n"
        if binary == "release/was-node":
            script += f'case "$1" in */b.json) cpus={shlex.quote(cpus[3])};; esac\n'
        script += f'exec taskset -c "$cpus" {shlex.quote(str(source))} "$@"\n'
        dest.write_text(script)
        dest.chmod(0o700)


def counters(pid):
    process = Path("/proc") / str(pid)
    switches = {}
    for task in (process / "task").iterdir():
        try:
            lines = (task / "status").read_text().splitlines()
        except FileNotFoundError:
            continue
        switches[task.name] = next(int(line.split()[-1]) for line in lines
                                   if line.startswith("voluntary_ctxt_switches:"))
    fields = (process / "stat").read_text().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK"), switches


def idle(path, seconds):
    previous = Path.cwd()
    os.chdir(path)
    try:
        with Cluster() as cluster:
            worker = cluster.start("idle", {"functions": [
                {"name": "inc", "module": "target/increment.wasm", "class": "best_effort"}]})
            proxy = cluster.router(worker)
            for endpoint in (worker, proxy):
                check(cli(endpoint, "invoke", "inc", 42)["output"] == 43, endpoint)
            time.sleep(.25)
            start = time.monotonic()
            before = {ep: counters(p.pid) for ep, p in cluster.processes.items()}
            time.sleep(seconds)
            after = {ep: counters(p.pid) for ep, p in cluster.processes.items()}
            result = dict(kind="idle", interval_seconds=time.monotonic() - start)
            for ep, role in ((worker, "worker"), (proxy, "proxy")):
                cpu, old = before[ep]
                end, new = after[ep]
                result[role] = dict(cpu_seconds=round(end - cpu, 6),
                                    voluntary_switches=sum(new[k] - old[k] for k in old.keys() & new.keys()),
                                    cpus=sorted(os.sched_getaffinity(cluster.processes[ep].pid)))
            # The direct probe wakes the worker before the proxy probe.
            for ep, role in ((worker, "direct"), (proxy, "proxy")):
                result[role + "_warmup_ns"] = cli(ep, "-n", 1, "-expect", 43, "bench", "inc", 42)["warmup_ns"]
            return result
    finally:
        os.chdir(previous)


def run(args):
    root = Path.cwd()
    suites = [("e2e", args.samples, 0), ("payload_cost", args.samples, 0)]
    if args.rate:
        suites.append(("payload_cost", args.arrivals, args.rate))
    if args.sensor:
        suites.append(("sensor", args.samples, 0))
    with tempfile.TemporaryDirectory(dir=root / "target") as tmp:
        builds = [("before", args.previous.resolve()), ("after", root / "target")]
        for label, build in builds:
            prepare(root, Path(tmp) / label, build, args.cpus)
        for i in range(args.pairs):
            for label, _ in builds:
                path = Path(tmp) / label
                for suite, n, rate in suites:
                    command = [sys.executable, root / "tests" / (suite + ".py"), "--samples", str(n)]
                    if suite == "payload_cost":
                        command.extend(["--rate", str(rate)])
                        if i % 2:
                            command.append("--reverse")
                    timeout = 300 + (4 * n / rate if rate else 0)
                    output = subprocess.check_output(command, cwd=path, text=True, timeout=timeout)
                    rows = [json.loads(line) for line in output.splitlines()]
                    check(len(rows) == (12 if suite == "sensor" else 4), (label, i, suite))
                    for row in rows:
                        check(row["output_checked"] and row["scheduled" if rate else "samples"] == n, row)
                        print(json.dumps(dict(row, run=i, build=label, kind=suite, rate=rate,
                                              cpu_sets=args.cpus)), flush=True)
                if args.idle_seconds:
                    print(json.dumps(dict(idle(path, args.idle_seconds), run=i, build=label)), flush=True)
            builds.reverse()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("previous", type=Path, help="trusted reference target directory")
    parser.add_argument("--pairs", type=int, default=4)
    parser.add_argument("--samples", type=int, default=10000)
    parser.add_argument("--rate", type=int, default=1000, help="binary calls/s, 0 disables fixed-rate tests")
    parser.add_argument("--arrivals", type=int, default=2000)
    parser.add_argument("--sensor", action="store_true", help="include all twelve WIT cases")
    parser.add_argument("--idle-seconds", type=int, default=0, help="Linux idle interval after each build")
    parser.add_argument("--cpus", nargs=4, metavar=("CLIENT", "PROXY", "WORKER", "SECOND_WORKER"),
                        help="Linux taskset CPU lists applied at process launch")
    args = parser.parse_args()
    if not (1 <= args.pairs <= 100 and 1 <= args.samples <= 1000000 and 1 <= args.arrivals <= 1000000
            and 0 <= args.rate <= 1000000 and 0 <= args.idle_seconds <= 3600):
        parser.error("invalid run count, sample count, rate or idle interval")
    if (args.cpus or args.idle_seconds) and not sys.platform.startswith("linux"):
        parser.error("CPU placement and idle sampling require Linux")
    if args.cpus and not shutil.which("taskset"):
        parser.error("--cpus requires taskset")
    for key in list(os.environ):
        if key.startswith("WAS_"):
            del os.environ[key]
    run(args)
