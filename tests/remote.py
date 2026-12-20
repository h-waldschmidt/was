"""Remote worker checks and cross-host latency measurements."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import time

from harness import Cluster, bench, check, cli, metric, raw


def run(args, cluster):
    remote = args.remote
    check(cli(remote, "health") == "ok", "remote health")
    count = metric(remote, "invocations", "inc")
    result = cli(remote, "-trace", "invoke", "inc", 41)
    node = result["node"]
    check(result["output"] == 42 and (not args.remote_node or node == args.remote_node), result)
    check(any(t["function"] == "inc" and t["id"] == result["id"] and t["node"] == node
              and t["output"] == 42 and t.get("trace_id") == result["trace_id"]
              for t in cli(remote, "traces")), "missing trace")
    check(metric(remote, "invocations", "inc") > count, "missing invocation metric")
    if args.bench_n:
        proxy = cluster.router(remote)
        bench(remote, args.bench_n, "direct_remote")
        bench(proxy, args.bench_n, "scheduler_to_remote")
        return

    binary = bytes(range(256)) * 256
    check(raw(remote, "upper", binary) == binary.upper(), "remote binary round trip")
    raw(remote, "inc", binary, b"400 ")
    config = json.loads(Path(args.local_config).read_text())
    config.pop("listen", None)
    local = cluster.start("local", config)
    for source, dest in [(local, remote), (remote, local)]:
        first = cli(source, "invoke", "inc", 5)
        second = cli(dest, "invoke", "square", first["output"])
        check(first["node"] == (node if source == remote else local[6:]), first)
        check(second["node"] == (node if dest == remote else local[6:]) and second["output"] == 36, second)

    proxy = cluster.router(local, remote)
    def square(i):
        result = cli(proxy, "invoke", "square", i, allowed=[503])
        if result == 503:
            return "rejected"
        check(result["output"] == i*i and result["node"] in (local[6:], node), result)
        return result["node"]

    # Short-lived processes rapidly reuse IPC slots. Use distinct values
    # across the entire run so that an old reply cannot look successful.
    with ThreadPoolExecutor(12) as pool:
        results = list(pool.map(square, range(1, 121)))
    check(local[6:] in results, results)
    traps = metric(remote, "traps", "spin")
    check(cli(proxy, "invoke", "spin", 0, allowed=[422]) == 422, "missing trap")
    check(metric(remote, "traps", "spin") == traps, "trap replayed")
    cluster.stop(local)
    first = cli(proxy, "invoke", "inc", 20, allowed=[502])
    check(first == 502 or (first["node"] == node and first["output"] == 21), first)
    event = cli(proxy, "invoke", "inc", 21)
    check(event["node"] == node and event["output"] == 22, event)
    cluster.start("local", config)
    time.sleep(1.1)
    event = cli(proxy, "invoke", "inc", 30)
    check(event["node"] == local[6:] and event["output"] == 31, event)
    print(json.dumps(dict(remote=node, local_calls=results.count(local[6:]),
                          remote_calls=results.count(node), rejected=results.count("rejected"),
                          failover_and_recovery=True)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--remote", required=True)
    parser.add_argument("--remote-node")
    parser.add_argument("--local-config", default="examples/b.json")
    parser.add_argument("--timeout", type=int, default=15)
    parser.add_argument("--bench-n", type=int, default=0)
    args = parser.parse_args()
    with Cluster(timeout=args.timeout) as cluster:
        run(args, cluster)
