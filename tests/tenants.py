"""Run identical local endpoints on private Docker IPC and resource boundaries."""
from concurrent.futures import ThreadPoolExecutor
import argparse
import json
import secrets
import subprocess
import time

from harness import check, wait_for


def counters(run, tenant, function):
    metrics = run("exec", "-T", tenant, "target/was", "-node", "shm://worker", "metrics")
    return {line.split("{", 1)[0]: float(line.split()[-1])
            for line in metrics.splitlines()
            if (f'function="{function}"' in line and
                line.startswith(("was_invocations_total{", "was_rejected_total{", "was_traps_total{",
                                 "was_queue_timeouts_total{", "was_reset_failures_total{",
                                 "was_queue_depth{"))) or
            line.startswith(("was_process_peak_rss_bytes{", "was_process_cpu_seconds_total{"))}


def reconcile(run, tenant, function, before, reports):
    after = counters(run, tenant, function)
    # An admitted queue timeout counts as an invocation. Require every client
    # timeout to have a matching worker record, so network timeouts fail here.
    totals = {k: sum(r["outcomes"][k] for r in reports) for k in ("ok", "timeout", "rejected")}
    for key, total in (("was_invocations_total", totals["ok"] + totals["timeout"] + len(reports)),
                       ("was_rejected_total", totals["rejected"]),
                       ("was_queue_timeouts_total", totals["timeout"])):
        check(after[key] - before[key] == total, (tenant, after, totals))
    check(after["was_traps_total"] == after["was_reset_failures_total"] == after["was_queue_depth"] == 0,
          after)
    return dict(cpu_seconds=round(after["was_process_cpu_seconds_total"] -
                                  before["was_process_cpu_seconds_total"], 6),
                peak_rss_bytes=int(after["was_process_peak_rss_bytes"]))


def neighbor_load(a, b, run, cli):
    before = {tenant: counters(run, tenant, "calc") for tenant in (a, b)}
    start = time.time_ns() // 1_000_000 + 2000

    def bench(tenant, at, n, *options):
        result = cli(tenant, "-expect", "11" if tenant == a else "100", "-n", str(n),
                     "-rate", "1000", "-start-at", str(at), "-in-flight", "4", "-preconnect",
                     *options, "bench", "calc", "10")
        counts = result["outcomes"]
        check(result["output_checked"] and result["load_connect"]["attempts"] == 0, result)
        check(counts["ok"] > 0 and counts["failed"] == counts["timeout"] == 0, result)
        check(result["scheduled"] == sum(counts.values()) == n * (3 if options else 1), result)
        return result

    # Tenant A changes from 1,000 to 10,000/s for 200 ms. Tenant B runs
    # equal fixed-rate probes during steady traffic and the scheduled burst.
    with ThreadPoolExecutor(3) as pool:
        load = pool.submit(bench, a, start, 2000, "-burst-rate", "10000")
        steady = pool.submit(bench, b, start + 1000, 200)
        burst = pool.submit(bench, b, start + 2000, 200)
        stream, normal, busy = load.result(), steady.result(), burst.result()
    check(all(phase["outcomes"]["ok"] > 0 for phase in stream["phases"]), stream)
    for tenant, reports in ((a, [stream]), (b, [normal, busy])):
        reconcile(run, tenant, "calc", before[tenant], reports)
    print(json.dumps(dict(burst=stream["phases"][1]["outcomes"], recovery=stream["recovery"],
                          neighbor_steady=normal["outcomes"], neighbor_burst=busy["outcomes"],
                          neighbor_steady_ns=normal["scheduled_to_reply_ns"],
                          neighbor_burst_ns=busy["scheduled_to_reply_ns"])))


def resource_pressure(a, b, run, cli, max_queue_us):
    # A has four bounded guest threads competing for one CPU. Each call checks
    # fresh memory, growth to 16 MiB and rejection of the next Wasm page.
    options = ["-max-queue-us", str(max_queue_us)] if max_queue_us is not None else []
    cli(a, "-class", "rt", "-deadline-us", "10000", "-fuel", "50000000", *options,
        "-concurrency", "4", "deploy", "pressure", "target/pressure.wasm")
    before = {a: counters(run, a, "pressure"), b: counters(run, b, "calc")}

    def bench(tenant, at=None):
        load = tenant == a
        n = 5000 if load else 1500
        flags = ["-start-at", str(at)] if at else []
        report = cli(tenant, "-expect", "10" if load else "100", "-n", str(n),
                     "-rate", "1000" if load else "500", "-in-flight", "12" if load else "4",
                     "-budget-us", "10000" if load else "1000", "-preconnect", *flags,
                     "bench", "pressure" if load else "calc", "10")
        counts = report["outcomes"]
        check(report["output_checked"] and report["load_connect"]["attempts"] == 0, report)
        check(counts["ok"] > 0 and counts["failed"] == 0, report)
        if not load or max_queue_us is None:
            check(counts["timeout"] == 0, report)
        check(report["scheduled"] == sum(counts.values()) == n, report)
        check(report["budget"]["on_time"] + report["budget"]["missed"] == n, report)
        return report

    quiet = bench(b)
    start = time.time_ns() // 1_000_000 + 2000
    with ThreadPoolExecutor(2) as pool:
        pressure = pool.submit(bench, a, start)
        neighbor = pool.submit(bench, b, start + 1000)
        load, busy = pressure.result(), neighbor.result()
    recovery = bench(b)
    resources = {
        "pressure": reconcile(run, a, "pressure", before[a], [load]),
        "neighbor": reconcile(run, b, "calc", before[b], [quiet, busy, recovery]),
    }
    cli(a, "delete", "pressure")
    check(cli(a, "invoke", "calc", "10")["output"] == 11, "worker did not recover")
    keys = ("outcomes", "budget", "scheduled_to_reply_ns", "deadline_misses", "worker_wait_ns")
    results = {label: {k: row[k] for k in keys}
               for label, row in (("pressure", load), ("quiet", quiet), ("overlap", busy),
                                  ("recovery", recovery))}
    print(json.dumps(dict(max_queue_us=max_queue_us, resources=resources, probes=results)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--max-queue-us", type=int, help="optional queue wait limit for tenant A's pressure function")
    args = parser.parse_args()
    if args.max_queue_us is not None and args.max_queue_us < 1:
        parser.error("--max-queue-us must be positive")
    project = "was-tenants-" + secrets.token_hex(6)
    compose = ["docker", "compose", "-p", project, "-f", "docker/tenants.yaml"]

    def run(*args, timeout=30):
        return subprocess.check_output(compose + list(args), timeout=timeout, text=True).strip()

    def cli(tenant, *args, missing=False):
        result = subprocess.run(compose + ["exec", "-T", tenant, "target/was", "-node",
                                          "shm://worker", *args],
                                text=True, capture_output=True, timeout=15)
        if missing:
            check(result.returncode != 0 and result.stderr.startswith("404 "), result)
            return
        check(result.returncode == 0, result)
        return json.loads(result.stdout)

    a, b = "tenant-a", "tenant-b"
    try:
        run("up", "--build", "--wait", "--wait-timeout", "60", timeout=1200)
        containers = json.loads(subprocess.check_output(
            ["docker", "inspect", run("ps", "-q", a), run("ps", "-q", b)], timeout=15))
        for container in containers:
            config = container["HostConfig"]
            check(config["IpcMode"] == "private" and config["NetworkMode"] == "none", "shared namespace")
            check(config["ReadonlyRootfs"] and not config["Privileged"], "writable or privileged worker")
            check(config["NanoCpus"] == 10**9 and config["Memory"] == 512 * 2**20
                  and config["PidsLimit"] == 128, "worker limits missing")

        for tenant, module in [(a, "increment"), (b, "square")]:
            cli(tenant, "deploy", "calc", f"target/{module}.wasm")
        left = cli(a, "async", "calc", "10")["job_id"]
        right = cli(b, "async", "calc", "10")["job_id"]
        check(left != right, "job IDs collided across tenants")
        for tenant, own, other, expected in [(a, left, right, 11), (b, right, left, 100)]:
            wait_for(lambda: cli(tenant, "job", own).get("output") == expected)
            cli(tenant, "job", other, missing=True)
            traces = [t["output"] for t in cli(tenant, "traces") if t["function"] == "calc"]
            check(traces == [expected], traces)

        neighbor_load(a, b, run, cli)
        resource_pressure(a, b, run, cli, args.max_queue_us)
        cli(a, "delete", "calc")
        cli(a, "invoke", "calc", "10", missing=True)
        check(cli(b, "invoke", "calc", "10")["output"] == 100, "cross-tenant deletion")
        run("kill", "-s", "SIGKILL", a)
        check(cli(b, "job", right)["output"] == 100, "peer result lost on worker failure")
        check(cli(b, "invoke", "calc", "11")["output"] == 121, "peer failed after worker exit")
        print("Private workers isolated deployments, jobs, traces and worker failure")
    except Exception:
        subprocess.run(compose + ["logs", "--tail", "30"], timeout=20)
        raise
    finally:
        run("down", "--volumes", "--rmi", "local", "--timeout", "5")


if __name__ == "__main__":
    main()
