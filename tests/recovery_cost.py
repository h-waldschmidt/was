"""Compare the same worker with volatile state and a recovered SQLite store."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
import json
import threading
import time

from harness import Cluster, check, checked_bench, cli, metric, resources, wait_for
from sensor import vectors


def jobs(worker, name, samples):
    report = cli(worker, "-n", samples, "-expect", 43, "bench-jobs", name, 42)
    check(report["output_checked"] and report["samples"] == samples and report["polls"] >= samples, report)
    for key in ("p50", "p95", "p99", "p99.9", "max"):
        check(0 < report["admission_ns"][key] <= report["time_to_result_ns"][key], report)
    return report


@contextmanager
def background_jobs(worker):
    stop = threading.Event()

    def run():
        while not stop.is_set():
            jobs(worker, "background", 2000)

    with ThreadPoolExecutor(max_workers=1) as pool:
        task = pool.submit(run)
        try:
            # Fill the history before measuring so each admission evicts a result.
            wait_for(lambda: task.done() or metric(worker, "invocations", "background") > 1024, 30)
            if task.done():
                task.result()
            yield
        finally:
            stop.set()
            task.result()


def measure(samples, rate, durable, churn=False):
    config = {"functions": [
        {"name": "inc", "module": "target/increment.wasm", "class": "best_effort"},
        {"name": "summary", "module": "target/sensor-summary.wasm", "class": "best_effort"},
    ]}
    if churn:
        config["functions"].append(dict(config["functions"][0], name="background"))
    with Cluster() as cluster:
        if durable:
            directory = cluster.path.resolve() / "state"
            directory.mkdir(mode=0o700)
            config["storage"] = dict(directory=str(directory))
            worker = cluster.start("cost", config)
            revision = cli(worker, "describe", "inc")["revision"]
            cluster.stop(worker)
            config["functions"] = []
        worker = cluster.start("cost", config)
        if durable:
            check(cli(worker, "describe", "inc")["revision"] == revision, "incorrect recovery")
        proxy = cluster.router(worker)
        cases = [("inc", "i32", "42", "43")]
        cases.extend(("summary", abi, data, expected)
                     for case, abi, data, expected in vectors() if case == "ok")

        def emit(report, route, cpu):
            after, peak = resources(worker)
            report.update(via=route, storage="sqlite" if durable else "memory",
                          worker_cpu_seconds=round(after - cpu, 6), worker_peak_rss_bytes=peak)
            print(json.dumps(report), flush=True)

        with background_jobs(worker) if churn else nullcontext():
            for route, endpoint in (("direct", worker), ("proxy", proxy)):
                for fn, abi, data, expected in cases:
                    before, _ = resources(worker)
                    if churn:
                        previous = metric(worker, "invocations", "background")
                        start = time.monotonic()
                    report = checked_bench(endpoint, samples, rate, fn, abi, data, expected)
                    if rate:
                        check(report["outcomes"]["ok"] > 0, report)
                    if churn:
                        count = metric(worker, "invocations", "background") - previous
                        check(count > 0, "missing concurrent job traffic")
                        report.update(background_calls=count,
                                      background_per_second=round(count / (time.monotonic() - start)))
                    emit(report, route, before)
        if churn:
            return
        # Jobs exercise separate commits for admission and completion. One
        # generator submits serially and checks the result before continuing.
        before, _ = resources(worker)
        emit(jobs(worker, "inc", samples), "jobs", before)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", type=int, default=10000)
    parser.add_argument("--rate", type=int, default=0, help="fixed rate for synchronous routes only")
    parser.add_argument("--reverse", action="store_true", help="run the recovered worker first")
    parser.add_argument("--churn", action="store_true", help="keep a second function submitting and evicting jobs")
    args = parser.parse_args()
    for mode in (args.reverse, not args.reverse):
        measure(args.samples, args.rate, mode, args.churn)
