#!/usr/bin/env python3
"""Check foreground latency and metric accounting during background calls."""
import concurrent.futures
import json
import secrets
import subprocess
import tempfile
import threading
import time
from pathlib import Path


def run_cli(node: str, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["target/was", "-node", f"shm://{node}", *args],
        capture_output=True,
        text=True,
        timeout=60 if "bench" in args else 8,
    )


def main() -> int:
    with tempfile.TemporaryDirectory(dir="target") as tmp:
        path = Path(tmp)
        name = "adm-" + secrets.token_hex(4)
        cfg = path / "cfg.json"
        cfg.write_text(json.dumps({
            "node": name,
            "functions": [
                {
                    "name": "rt_inc",
                    "module": "target/increment.wasm",
                    "class": "rt",
                    "deadline_us": 50000,
                },
                {
                    "name": "be_inc",
                    "module": "target/increment.wasm",
                    "class": "best_effort",
                    "concurrency": 2,
                },
            ],
        }))
        log = path / "worker.log"
        with log.open("w") as stderr, subprocess.Popen(
            ["target/release/was-node", str(cfg)], stderr=stderr
        ) as worker:
            try:
                for _ in range(60):
                    text = log.read_text()
                    if f"listening on shm://{name}" in text:
                        break
                    if worker.poll() is not None:
                        raise RuntimeError(f"worker exited early ({worker.returncode}):\n{text}")
                    time.sleep(0.05)
                assert run_cli(name, "health").returncode == 0, f"health failed:\n{log.read_text()}"

                samples = 1000
                clients = 8
                ready = threading.Barrier(clients + 1)

                def measure(function):
                    ready.wait(timeout=10)
                    run = run_cli(name, "-n", str(samples), "-expect", "42", "bench", function, "41")
                    if run.returncode:
                        raise RuntimeError(f"{function} benchmark failed: {run.stderr}")
                    report = json.loads(run.stdout)
                    if report["samples"] != samples or not report["output_checked"]:
                        raise RuntimeError(f"incomplete {function} run")
                    return report

                # Use long-lived clients for both classes. Eight outstanding calls
                # fit the background queue, so any rejection is a failure.
                with concurrent.futures.ThreadPoolExecutor(max_workers=clients) as pool:
                    background = [pool.submit(measure, "be_inc") for _ in range(clients)]
                    foreground = measure("rt_inc")
                    be_ok = sum(f.result()["samples"] + 1 for f in background)

                m = run_cli(name, "metrics")
                assert m.returncode == 0, f"metrics failed: {m.stderr}"

                def metric(key, function, extra=""):
                    prefix = f'was_{key}{{node="{name}",function="{function}",'
                    values = [int(line.split()[-1]) for line in m.stdout.splitlines()
                              if line.startswith(prefix) and extra in line]
                    if len(values) != 1:
                        raise RuntimeError(f"missing or duplicate {key} for {function}")
                    return values[0]

                # Bench adds a single warm-up. All clients have stopped before this scrape.
                for fn, calls in (("rt_inc", samples + 1), ("be_inc", be_ok)):
                    if (metric("invocations_total", fn) != calls
                            or metric("elapsed_ns_count", fn) != calls
                            or metric("elapsed_ns_bucket", fn, 'le="+Inf"') != calls
                            or metric("rejected_total", fn) != 0
                            or metric("traps_total", fn) != 0):
                        raise RuntimeError(f"inconsistent counters for {fn}")
                summary = {"foreground": foreground, "background_calls": be_ok}
                print(json.dumps(summary, indent=2))
                return 0
            finally:
                worker.terminate()
                try:
                    worker.wait(timeout=6)
                except subprocess.TimeoutExpired:
                    worker.kill()
                    worker.wait()


if __name__ == "__main__":
    raise SystemExit(main())
