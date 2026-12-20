"""Exercise the local worker, control plane, lifecycle and fencing."""
from concurrent.futures import ThreadPoolExecutor
import argparse
import json
import subprocess
import time

from harness import Cluster, bench, check, checked_bench, cli, metric, raw, wait_for


def isolation(cluster):
    module = "target/counter.wasm"
    base = {"module": module, "class": "best_effort"}
    functions = [dict(base, name="counter", stateful=True), dict(base, name="fresh", concurrency=2)]
    worker = cluster.start("isolation", {"functions": functions})
    def invoke(name, value):
        return cli(worker, "invoke", name, value)["output"]

    check(cli(worker, "describe", "counter")["stateful"], "missing state policy")
    check(invoke("counter", 7) == 0 and invoke("counter", 9) == 7, "lost successful state")
    check(cli(worker, "invoke", "counter", -1, allowed=[422]) == 422, "missing trap")
    check(invoke("counter", 11) == 0, "trap leaked state")
    with ThreadPoolExecutor(4) as pool:
        results = list(pool.map(lambda i: invoke("fresh", i), range(1, 17)))
    check(results == [0] * 16, results)
    check(cli(worker, "pipeline", "fresh,fresh", 12)["output"] == 0, "pipeline leaked state")
    job = cli(worker, "async", "fresh", 17)
    wait_for(lambda: cli(worker, "job", job["job_id"]).get("output") == 0)
    check(invoke("fresh", 19) == 0, "async leaked state")

    rejected = cli(worker, "-stateful", "-concurrency", 2, "deploy", "counter", module, allowed=[400])
    check(rejected == 400 and invoke("counter", 1) == 11, "invalid replacement changed live state")
    deployed = cli(worker, "deploy", "counter", module)
    check(not deployed["stateful"] and not cli(worker, "describe", "counter")["stateful"], deployed)
    check(invoke("counter", 7) == invoke("counter", 8) == 0, "default deployment retained state")
    deployed = cli(worker, "-stateful", "deploy", "counter", module)
    check(deployed["stateful"] and invoke("counter", 3) == 0 and invoke("counter", 4) == 3, deployed)
    cluster.stop(worker)
    worker = cluster.start("isolation", {"functions": functions})
    check(invoke("counter", 1) == 0, "state survived restart")
    replacement = cli(worker, "async", "fresh", 42)
    wait_for(lambda: cli(worker, "job", replacement["job_id"]).get("output") == 0)
    check(cli(worker, "job", job["job_id"], allowed=[404]) == 404, "old ID resolved after restart")
    cluster.stop(worker)


def calls(a, b):
    event = cli(a, "invoke", "inc", 41)
    check(event["output"] == 42 and event["node"] == a[6:], event)
    check(any(t["id"] == event["id"] and t["function"] == "inc" and t["output"] == 42
              for t in cli(a, "traces")), event)
    check(cli(b, "invoke", "square", -6)["output"] == 36, "negative input")
    check(cli(a, "call", "upper", "hello wasm!")["output_payload"] == "HELLO WASM!", "bytes")
    binary = bytes(range(256)) * 256
    check(raw(a, "upper", binary) == binary.upper(), "64 KiB binary round trip")
    check(raw(a, "upper", b"") == b"", "empty payload")
    raw(a, "upper", binary + b"x", b"payload exceeds")
    raw(a, "inc", b"1", b"400 ")
    result = cli(a, "pipeline", "inc,square", 5)
    check(result["output"] == 36 and len(result["steps"]) == 2, result)
    check(cli(a, "pipeline", "upper,upper", "abc")["output_payload"] == "ABC", "pipeline")
    for module, status, output in [("increment", "deployed", 11), ("square", "updated", 100)]:
        result = cli(a, "deploy", "dyn", f"target/{module}.wasm")
        check(result["status"] == status and result["abi"] == "i32", result)
        check(any(f["name"] == "dyn" and f["abi"] == "i32" for f in cli(a, "list")), "missing dyn")
        check(cli(a, "invoke", "dyn", 10)["output"] == output, module)
    check(cli(a, "delete", "dyn")["status"] == "deleted", "delete")
    queued = cli(a, "async", "inc", 41)
    check(queued["status"] == "queued", queued)
    wait_for(lambda: cli(a, "job", queued["job_id"]).get("output") == 42)
    stats = json.loads(subprocess.check_output(
        ["target/was-connector", "-target", a, "-function", "upper", "-concurrency", "2"],
        input=b"alpha\nbeta\ngamma\n", timeout=10))
    check(stats["processed"] == stats["acked"] == 3 and stats["dlqed"] == 0, stats)
    check(cli(b + "," + a, "invoke", "simd", -1, via="-nodes")["output"] == 32, "SIMD")
    with ThreadPoolExecutor(4) as pool:
        results = list(pool.map(lambda n: cli(a, "invoke", "square", n)["output"], [10, 20, 30, 40]))
        check(results == [100, 400, 900, 1600], results)
    for name, code in [("dyn", 404), ("missing", 404), ("tick", 409), ("spin", 422)]:
        check(cli(a, "invoke", name, 0, allowed=[code]) == code, name)
    check(cli(a, "invoke", "inc", -1)["output"] == 0 and metric(a, "traps", "spin") == 1, "trap")
    wait_for(lambda: any(t["function"] == "tick" and t["output"] == 3 for t in cli(a, "traces")))


def routing(cluster, a, b):
    router = cluster.router(a, b)
    for via in ["-node", "-scheduler"]:
        result = cli(router, "invoke", "inc", 6, via=via)
        check(result["node"] == a[6:] and result["output"] == 7, result)
    check(cli(router, "invoke", "spin", 0, allowed=[422]) == 422, "trap")
    check(metric(a, "traps", "spin") == 2 and metric(b, "invocations", "spin") == 0, "replay")
    for endpoint in (a, router):
        for name, abi, data, expected in (("inc", "i32", "42", "43"), ("upper", "raw", "61ff", "41ff")):
            serial = checked_bench(endpoint, 10, 0, name, abi, data, expected, ipc_timing=True)
            check(all(0 <= row["index"] < 10 and row["start_delay_ns"] == 0
                      for row in serial["slowest_calls"]), serial)
        report = cli(endpoint, "-rate", 100, "-in-flight", 1, "-n", 10, "bench", "inc", 42)
        check(report["warmup_connect"]["attempts"] == 1, report)
        check(report["load_connect"]["attempts"] == 0, report)
        check(report["outcomes"]["ok"] > 0 and sum(report["outcomes"].values()) == 10, report)
        check(report["scheduled_to_reply_ns"]["max"] >= report["round_trip_ns"]["max"], report)
        check(report["worker_elapsed_ns"]["max"] >= report["worker_wait_ns"]["max"], report)
    cluster.stop(a)
    after = cli(router, "invoke", "inc", 7, allowed=[502])
    check(after == 502 or (after["node"] == b[6:] and after["output"] == 8), after)
    for via in ["-node", "-scheduler"]:
        result = cli(router, "invoke", "inc", 8, via=via)
        check(result["node"] == b[6:] and result["output"] == 9, result)

    dynamic = cluster.router(name="dynamic", heartbeat_ttl_ms=1500)
    for attempt in range(2):
        check(cli(dynamic, "invoke", "inc", 0, allowed=[503]) == 503, "expected no capacity")
        joining = cluster.worker("joining", scheduler=dynamic, heartbeat_ms=500, capacity=3)

        def registered(stale):
            nodes = cli(dynamic, "nodes")
            return len(nodes) == 1 and nodes[0]["address"] == joining and nodes[0]["dynamic"] and (
                nodes[0]["capacity"] == 3 and nodes[0]["stale"] == stale)

        wait_for(lambda: registered(False))
        if attempt == 0:
            time.sleep(2)  # Longer than one registration TTL.
            check(cli(dynamic, "invoke", "inc", 9)["output"] == 10, "renewal")
            cluster.stop(joining)
            wait_for(lambda: registered(True))
        else:
            check(cli(dynamic, "invoke", "inc", 9, via="-scheduler")["output"] == 10, "restart")


def function_placement(cluster):
    router = cluster.router(name="inventory", heartbeat_ttl_ms=60000)
    state = cluster.path / "state"
    state.mkdir(mode=0o700)
    # Each update must propagate well before the next periodic heartbeat.
    config = dict(scheduler=router, heartbeat_ms=30000, functions=[],
                  storage={"directory": str(state)})
    blank = cluster.start("blank", config)

    def advertised(worker, names):
        wait_for(lambda: any(n["address"] == worker and n.get("functions") == names
                             for n in cli(router, "nodes")), timeout=5)

    advertised(blank, [])
    active = cluster.worker("active", scheduler=router, heartbeat_ms=30000)
    advertised(active, ["inc", "simd", "spin", "square", "upper"])
    for via in ("-node", "-scheduler"):
        result = cli(router, "invoke", "inc", 5, via=via)
        check(result["node"] == active[6:] and result["output"] == 6, result)
        check(raw(router, "upper", b"abc", via=via) == b"ABC", via)
        check(cli(router, "invoke", "tick", 5, via=via, allowed=[404]) == 404, via)
    revision = cli(blank, "deploy", "extra", "target/square.wasm")["revision"]
    advertised(blank, ["extra"])
    check(cli(router, "invoke", "extra", 5)["output"] == 25, "missing new function")
    cli(blank, "delete", "extra")
    advertised(blank, [])
    check(cli(router, "invoke", "extra", 5, allowed=[404]) == 404, "stale catalog")
    cli(blank, "rollback", "extra", revision)
    advertised(blank, ["extra"])
    cluster.stop(blank)
    cluster.stop(router)
    router = cluster.router(name="inventory", heartbeat_ttl_ms=60000)
    blank = cluster.start("blank", config)
    advertised(blank, ["extra"])
    check(cli(router, "invoke", "extra", 5)["output"] == 25, "missing restored function")
    # Simulate a stale placement with an unfiltered static replica. Rerouting
    # a marked pre-admission 404 must preserve the exact body and execute once.
    stale = cluster.router(blank, active, name="stale")
    binary = bytes(range(256)) * 256
    before = metric(active, "invocations", "upper")
    for via in ("-node", "-scheduler"):
        check(raw(stale, "upper", binary, via=via) == binary.upper(), via)
    check(metric(active, "invocations", "upper") == before + 2, "lost or replayed raw call")
    cluster.stop(stale)
    cluster.stop(blank)
    cluster.stop(active)
    cluster.stop(router)


def fencing(cluster):
    router = cluster.router(name="leases")
    config = dict(scheduler=router, heartbeat_ms=500, functions=[dict(
        name="tick", module="target/increment.wasm", period_us=50000, input=1,
        fenced=True, **{"class": "best_effort"})])

    def holder(worker, epoch):
        lease, = cli(router, "leases")
        check(lease["name"] == "tick" and lease["holder"] == worker[6:] and lease["epoch"] == epoch, lease)

    first = cluster.start("first", config)
    wait_for(lambda: len(cli(first, "traces")) >= 2)
    holder(first, 1)
    check(cli(first, "deploy", "tick", "target/square.wasm", allowed=[409]) == 409,
          "live update silently removed periodic fencing")
    check(cli(first, "describe", "tick")["periodic"], "fenced generation was replaced")
    standby = cluster.start("standby", config)
    wait_for(lambda: metric(standby, "periodic_standby_skips", "tick") > 0)
    check(not cli(standby, "traces"), "standby ran before takeover")
    cluster.stop(first)
    wait_for(lambda: len(cli(standby, "traces")) >= 2, 15)
    holder(standby, 2)
    # Restart while the old grant may still be live. The new coordinator
    # must withhold grants even though its in-memory table is empty.
    skips = metric(standby, "periodic_standby_skips", "tick")
    cluster.stop(router)
    start = time.monotonic()
    router = cluster.router(name="leases")
    wait_for(lambda: metric(standby, "periodic_standby_skips", "tick") > skips)
    check(not cli(router, "leases"), "restart bypassed grace period")
    wait_for(lambda: cli(router, "leases"), timeout=12)
    check(time.monotonic() - start >= 5, "coordinator granted a lease too early")
    holder(standby, 1)
    before = cli(standby, "traces")
    wait_for(lambda: before != cli(standby, "traces"))
    cluster.stop(router)
    time.sleep(5.2)
    before = cli(standby, "traces")
    skips = metric(standby, "periodic_standby_skips", "tick")
    time.sleep(0.5)
    check(before == cli(standby, "traces") and metric(standby, "periodic_standby_skips", "tick") > skips,
          "standby failed to self-fence")
    cli(standby, "delete", "tick")
    check(cli(standby, "deploy", "tick", "target/square.wasm", allowed=[409]) == 409,
          "deletion bypassed the configured fence")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--samples", type=int)
    args = parser.parse_args()
    with Cluster() as cluster:
        a = cluster.worker("a", "examples/a.json")
        b = cluster.worker("b")
        if args.samples is not None:
            bench(a, args.samples, "direct_a")
            bench(b, args.samples, "direct_b")
            router = cluster.router(a, b)
            bench(router, args.samples, "scheduler")
            bench(router, args.samples, "lease", via="-scheduler")
        else:
            isolation(cluster)
            calls(a, b)
            routing(cluster, a, b)
            function_placement(cluster)
            fencing(cluster)
            print("Local invocation, deployment, registration and fencing passed")
