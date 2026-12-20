"""Compare checked binary calls over direct and proxied shared memory."""
import argparse
import json

from harness import Cluster, check, checked_bench, metric, resources


def measure(samples, rate, reverse=False, ipc_timing=False):
    with Cluster() as cluster:
        worker = cluster.start("payload", {"functions": [
            {"name": "upper", "module": "target/upper.wasm", "class": "best_effort",
             "fuel": 3000000},
        ]})
        proxy = cluster.router(worker)
        # Both hexadecimal arguments must fit the host's exec argument limits.
        cases = [(route, endpoint, size)
                 for route, endpoint in (("direct", worker), ("proxy", proxy))
                 for size in (4096, 49152)]
        for route, endpoint, size in reversed(cases) if reverse else cases:
            data = bytes(range(256)) * (size // 256)
            before = metric(worker, "invocations", "upper")
            counters = {"worker": worker}
            if endpoint == proxy:
                counters["proxy"] = proxy
            start = {key: resources(addr)[0] for key, addr in counters.items()}
            report = checked_bench(endpoint, samples, rate, "upper", "raw",
                                   data.hex(), data.upper().hex(), ipc_timing=ipc_timing)
            completed = report["outcomes"]["ok"] if rate else report["samples"]
            check(completed > 0 and metric(worker, "invocations", "upper") == before + completed + 1,
                  report)  # Includes the single checked warm-up.
            for key, addr in counters.items():
                cpu, peak = resources(addr)
                report[key + "_cpu_seconds"] = round(cpu - start[key], 6)
                report[key + "_peak_rss_bytes"] = peak
            print(json.dumps(dict(report, via=route, input_bytes=size, output_bytes=size)), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", type=int, default=10000)
    parser.add_argument("--rate", type=int, default=0)
    parser.add_argument("--reverse", action="store_true")
    parser.add_argument("--ipc-timing", action="store_true", help="include native client timings for slow calls")
    args = parser.parse_args()
    measure(args.samples, args.rate, args.reverse, args.ipc_timing)
