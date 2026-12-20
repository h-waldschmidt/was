"""Measure the caller-visible cost of a fresh core instance under the same load."""
import argparse
import json

from harness import Cluster, check, cli, metric, resources


def measure(samples, rate, stateful, preconnect):
    base = {"stateful": stateful, "class": "best_effort"}
    functions = [dict(base, name="inc", module="target/increment.wasm"),
                 dict(base, name="upper", module="target/upper.wasm")]
    with Cluster() as cluster:
        worker = cluster.start("state", {"functions": functions})
        proxy = cluster.router(worker)
        check(cli(worker, "describe", "inc")["stateful"] == stateful, "wrong state policy")
        for route, endpoint in (("direct", worker), ("proxy", proxy)):
            for fn, args, data in (("inc", ["-expect", 43], "42"),
                                   ("upper", ["-abi", "bytes", "-expect", "HELLO"], "hello")):
                if preconnect:
                    args.append("-preconnect")
                before_rejected = metric(worker, "rejected", fn)
                if route == "proxy":
                    before_proxy, _ = resources(proxy)
                cpu, _ = resources(worker)
                report = cli(endpoint, *args, "-rate", rate, "-n", samples, "bench", fn, data)
                after, peak = resources(worker)
                if route == "proxy":
                    used, rss = resources(proxy)
                    report.update(proxy_cpu_seconds=round(used-before_proxy, 6), proxy_peak_rss_bytes=rss)
                if rate:
                    outcomes = report["outcomes"]
                    refused = metric(worker, "rejected", fn) - before_rejected
                    check(0 <= refused <= outcomes["rejected"], report)
                    check(route == "proxy" or refused == outcomes["rejected"], report)
                    report.update(worker_rejected=refused, proxy_rejected=outcomes["rejected"]-refused)
                    if preconnect:
                        check(report["preconnect"]["attempts"] == 8, report)
                        check(report["warmup_connect"]["attempts"] == report["load_connect"]["attempts"] == 0, report)
                    else:
                        check(report["warmup_connect"]["attempts"] == 1, report)
                    check(report["load_connect"]["failures"] == 0, report)
                    check(outcomes["ok"] > 0 and sum(outcomes.values()) == samples, report)
                    check(outcomes["failed"] == outcomes["timeout"] == 0, report)
                else:
                    check(report["samples"] == samples, report)
                check(metric(worker, "reset_failures", fn) == 0, "failed to reset " + fn)
                report.update(via=route, stateful=stateful, worker_cpu_seconds=round(after-cpu, 6),
                              worker_peak_rss_bytes=peak)
                print(json.dumps(report), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", type=int, default=10000)
    parser.add_argument("--rate", type=int, default=0)
    parser.add_argument("--preconnect", action="store_true")
    args = parser.parse_args()
    for reuse in (False, True):
        measure(args.samples, args.rate, reuse, args.preconnect)
