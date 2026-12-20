"""Exercise the actual SPIFFE CLI, proxy and private Rust worker across Docker peers."""
from contextlib import contextmanager
import base64
import json
import select
import subprocess
import time

from harness import check, wait_for


def line(stream):
    if not select.select([stream], [], [], 20)[0]:
        raise TimeoutError("workload fixture startup")
    value = stream.readline().strip()
    check(value, "workload fixture stopped")
    return value


@contextmanager
def agent(container, identity):
    with subprocess.Popen(["docker", "exec", "-i", "-e", "TEST_WORKLOAD_ID=" + identity,
                           container, "tests/identity-test", "-test.run=^TestDockerWorkloadAgent$",
                           "-test.timeout=120s"], text=True, stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE) as process:
        try:
            yield process
        finally:
            process.stdin.close()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                raise
            check(process.returncode == 0, process.stdout.read())


def workload(server, client, ip):
    proxy = "spiffe://example.org/a/proxy"
    caller = "spiffe://example.org/a/caller"
    worker = "spiffe://example.org/a/worker"
    other = "spiffe://example.org/a/other"
    with agent(server, proxy) as left, agent(client, caller) as right, \
            agent(server, worker) as node, agent(client, other) as second_client:
        agents = [left, right, node, second_client]
        roots = [base64.b64decode(line(p.stdout), validate=True) for p in agents]
        for p, bundle in zip(agents, [b"".join(roots[1:]), roots[0], roots[0], roots[0]]):
            p.stdin.write(base64.b64encode(bundle).decode() + "\n")
            p.stdin.flush()
        socket, peer, node_socket, other_peer = [line(p.stdout) for p in agents]
        check(all(s.startswith("unix:///") for s in (socket, peer, node_socket, other_peer)), "missing Workload API")

        def run(*args, **kwargs):
            return subprocess.run(["docker", "exec", *args], text=True, capture_output=True,
                                  timeout=15, **kwargs)

        audit = "/tmp/private-audit/events.db"
        run(server, "mkdir", "-m", "700", "/tmp/private-audit", check=True)
        config = json.loads(run(server, "cat", "examples/spiffe-proxy.json", check=True).stdout)
        config.update(listen=ip + ":0", heartbeat_ttl_ms=2500)
        policy = "/tmp/private-audit/revocations.json"
        run(server, "sh", "-c", 'echo "[]" >"$1"', "sh", policy, check=True)
        config["spiffe"].update(revocations_file=policy, audit_db=audit, grants=[dict(
            client=caller, max_in_flight=1, invoke=["inc", "demo"],
            submit=["inc", "demo"], jobs=["demo"], traces=["demo"],
            deploy=["demo"], delete=["demo"]), dict(client=other, submit=["demo"], jobs=["demo"])])
        run("-i", server, "sh", "-c", "cat >/tmp/proxy.json", input=json.dumps(config), check=True)
        run("-d", "-e", "SPIFFE_ENDPOINT_SOCKET=" + socket, server, "sh", "-c",
            "echo $$ >/tmp/proxy.pid; exec target/was-scheduler /tmp/proxy.json 2>/tmp/proxy.log", check=True)
        ready = wait_for(lambda: next((s for s in run(server, "cat", "/tmp/proxy.log").stdout.splitlines()
                                       if s.startswith("listening with TLS 1.3 on ")), None), 15)
        endpoint = "https://" + ready.split()[-1]

        def revoke(entries):
            message = "SPIFFE revocations reloaded"

            def reload_count():
                return run(server, "cat", "/tmp/proxy.log", check=True).stdout.count(message)

            previous = reload_count()
            run("-i", server, "sh", "-ec",
                'cat >"$1.new"; mv "$1.new" "$1"; kill -HUP "$(cat /tmp/proxy.pid)"',
                "sh", policy, input=json.dumps(entries), check=True)
            wait_for(lambda: reload_count() > previous)

        def cli(*args, denied=None, retry_unavailable=False, retry_missing=False, identity=caller):
            endpoint_socket = {caller: peer, other: other_peer}[identity]
            flags = [] if "invoke" in args else ["-worker", "worker"]
            result = run("-e", "SPIFFE_ENDPOINT_SOCKET=" + endpoint_socket, "-e", "WAS_SPIFFE_ID=" + identity,
                         "-e", "WAS_SPIFFE_SERVER_ID=" + proxy, client, "target/was",
                         "-node", endpoint, *flags, *args)
            if retry_unavailable and result.returncode and result.stderr.startswith("503 "):
                return None
            if retry_missing and result.returncode and result.stderr.startswith("404 "):
                return None
            if denied:
                check(result.returncode and result.stderr.startswith(str(denied) + " "), result)
                return
            check(result.returncode == 0, result)
            if args[0] == "logs":
                return [json.loads(row) for row in result.stdout.splitlines()]
            return json.loads(result.stdout)

        cli("invoke", "inc", "5", denied=503)
        settings = json.loads(run(server, "cat", "examples/spiffe-worker.json", check=True).stdout)
        settings["heartbeat_ms"] = 500
        settings["spiffe_registration"]["proxy"] = endpoint.removeprefix("https://")

        # Two record slots but only one integer result fits. A second
        # completion must leave the first client's history untouched.
        settings["spiffe_registration"]["job_quotas"].append(dict(
            client=other, limits=dict(max_pending=2, max_jobs=2, max_result_bytes=4)))

        def start_worker(cfg, expected="SPIFFE worker registered"):
            run("-i", server, "sh", "-c", "cat >/tmp/private.json", input=json.dumps(cfg), check=True)
            run(server, "sh", "-c", ": >/tmp/private.log", check=True)
            run("-d", "-e", "SPIFFE_ENDPOINT_SOCKET=" + node_socket, server, "sh", "-c",
                "echo $$ >/tmp/private.pid; exec target/release/was-node /tmp/private.json 2>/tmp/private.log",
                check=True)
            try:
                wait_for(lambda: expected in run(server, "cat", "/tmp/private.log").stdout, 15)
            except TimeoutError:
                raise RuntimeError(run(server, "cat", "/tmp/private.log", "/tmp/proxy.log").stdout)

            return run(server, "cat", "/tmp/private.pid", check=True).stdout.strip()

        def stop_worker(pid):
            run(server, "sh", "-c", 'kill "$@"', "sh", "-TERM", pid, check=True)
            wait_for(lambda: run(server, "sh", "-c", 'kill "$@"', "sh", "-0", pid).returncode != 0)

        wrong = dict(settings, spiffe_registration=dict(settings["spiffe_registration"], proxy_id=caller))
        rejected = start_worker(wrong, "SPIFFE registration failed")
        cli("invoke", "inc", "5", denied=503)
        stop_worker(rejected)

        run(server, "mkdir", "-m", "700", "/tmp/private-state", check=True)
        settings["storage"] = dict(directory="/tmp/private-state")
        pid = start_worker(settings)
        # A healthy worker must keep its lease beyond the original TTL.
        time.sleep(3)
        check(cli("invoke", "inc", "5")["output"] == 6, "worker did not renew")
        revoke([worker])
        cli("invoke", "inc", "5", denied=503)
        revoke([])
        restored = wait_for(lambda: cli("invoke", "inc", "5", retry_unavailable=True))
        check(restored["output"] == 6, "worker failed to re-register after revocation")
        print("SPIFFE live revocation and worker re-registration passed")
        cli("deploy", "inc", "target/square.wasm", denied=403)
        check(cli("invoke", "inc", "5")["output"] == 6, "unauthorized replacement")
        deployed = cli("deploy", "demo", "target/square.wasm")
        check(deployed["status"] == "deployed", "deployment failed")
        build = ["-build", deployed["sha256"], "-contract", deployed["contract_sha256"]]
        cli(*build, "invoke", "demo", "5", identity=other, denied=403)
        cli("-build", "0" * 64, "invoke", "demo", "5", denied=404)
        check(wait_for(lambda: cli(*build, "invoke", "demo", "5", retry_missing=True))["output"] == 25,
              "wrong SPIFFE build")
        first = cli("async", "inc", "5")["job_id"]
        second = cli("async", "demo", "5")["job_id"]
        cli("job", "inc", first, denied=403)
        cli("job", "demo", first, denied=404)
        wait_for(lambda: cli("-wait-ms", "1000", "job", "demo", second).get("output") == 25)
        cli("-wait-ms", "1000", "job", "demo", second, identity=other, denied=404)
        old = cli("async", "demo", "6", identity=other)["job_id"]
        wait_for(lambda: cli("job", "demo", old, identity=other).get("output") == 36)
        cli("job", "demo", old, denied=404)
        new = cli("async", "demo", "7", identity=other)["job_id"]
        wait_for(lambda: cli("job", "demo", new, identity=other).get("output") == 49)
        cli("job", "demo", old, identity=other, denied=404)
        check(cli("job", "demo", second)["output"] == 25, "another client evicted a result")
        print("SPIFFE same-function caller isolation and result byte quota passed")
        for command in ("logs", "traces"):
            cli(command, "inc", denied=403)
            records = cli(command, "demo")
            check(records and all(t["function"] == "demo" for t in records), records)
        cli("delete", "inc", denied=403)
        check(cli("delete", "demo")["status"] == "deleted", "delete failed")
        cli("invoke", "demo", "5", denied=404)
        # Query through an independent read-only connection while the proxy is live.
        inspect = """import json, sqlite3, sys
db = sqlite3.connect("file:" + sys.argv[1] + "?mode=ro", uri=True)
print(json.dumps(db.execute("SELECT proxy, caller, worker, action, function, status, outcome "
                            "FROM audit_events ORDER BY id").fetchall()))
"""
        events = json.loads(run(server, "python3", "-c", inspect, audit, check=True).stdout)
        check(events == [[proxy, caller, "worker", "deploy", "inc", 403, "denied"],
                         [proxy, caller, "worker", "deploy", "demo", 201, "applied"],
                         [proxy, caller, "worker", "delete", "inc", 403, "denied"],
                         [proxy, caller, "worker", "delete", "demo", 200, "applied"]], events)
        reads = json.loads(run(server, "python3", "-c", inspect.replace("audit_events", "audit_reads"),
                               audit, check=True).stdout)
        # Polling a queued job can add further successful reads.
        check(all(row[:3] in ([proxy, caller, "worker"], [proxy, other, "worker"])
                  for row in reads), reads)
        for action in ("traces", "jobs"):
            check([proxy, caller, "worker", action, "inc", 403, "denied"] in reads, reads)
            check([proxy, caller, "worker", action, "demo", 200, "read"] in reads, reads)
        check([proxy, other, "worker", "jobs", "demo", 404, "rejected"] in reads, reads)
        # Exercise the shipped exporter on the live WAL. Only the read
        # stream is eligible for removal in this run.
        cutoff = run(server, "python3", "-c",
                     "from datetime import datetime, timezone; print(datetime.now(timezone.utc).isoformat())",
                     check=True).stdout.strip()
        for stream, rows, flags in (("changes", events, []), ("reads", reads, ["--prune"])):
            path = f"/tmp/private-audit/{stream}.jsonl"
            summary = json.loads(run(server, "target/was-scheduler", "audit-export", "--stream", stream,
                                     "--before", cutoff, *flags, audit, path, check=True).stdout)
            check(summary["exported"] == len(rows) and summary["pruned"] == (len(rows) if flags else 0), summary)
            data = run(server, "cat", path, check=True).stdout
            check(first not in data and second not in data, "job ID in export")
            archived = [json.loads(line) for line in data.splitlines()]
            fields = ("proxy", "caller", "worker", "action", "function", "status", "outcome")
            check([[r[k] for k in fields] for r in archived] == rows, "audit export mismatch")
        check(json.loads(run(server, "python3", "-c", inspect, audit, check=True).stdout) == events,
              "read cleanup changed deployment history")
        cli("job", "demo", second)
        read_ids = run(server, "python3", "-c",
                       "import sqlite3,sys; print(sqlite3.connect(sys.argv[1]).execute("
                       "'SELECT count(*),max(id) FROM audit_reads').fetchone())", audit, check=True).stdout
        check(read_ids.strip() == str((1, len(reads) + 1)), read_ids)
        print("SPIFFE audit export, independent read retention and continued operation passed")
        run(server, "sh", "-c", 'kill "$@"', "sh", "-STOP", pid, check=True)
        try:
            time.sleep(3)
            cli("invoke", "inc", "5", denied=503)
        finally:
            run(server, "sh", "-c", 'kill "$@"', "sh", "-CONT", pid, check=True)
        renewed = wait_for(lambda: cli("invoke", "inc", "5", retry_unavailable=True))
        check(renewed["output"] == 6, "worker failed to renew")
        stop_worker(pid)
        log = run(server, "cat", "/tmp/private.log", check=True).stdout
        check("SPIFFE worker drained" in log, log)
        cli("invoke", "inc", "5", denied=503)
        pid = start_worker(settings)
        check(cli("job", "demo", second)["output"] == 25, "lost caller result")
        check(cli("job", "demo", new, identity=other)["output"] == 49, "lost second caller result")
        cli("job", "demo", old, identity=other, denied=404)
        cli("job", "demo", second, identity=other, denied=404)
        cli("invoke", "demo", "5", denied=404)
        stop_worker(pid)
        print("SPIFFE job ownership, eviction and deletion survived worker restart")
        # A proxy grant alone must never fall back to a shared job store.
        settings["spiffe_registration"].pop("job_quotas")
        start_worker(settings)
        cli("async", "inc", "7", denied=403)
        cli("job", "demo", second, denied=404)
        check(cli("invoke", "inc", "7")["output"] == 8, "replacement failed")
        print("SPIFFE worker registration, renewal, expiry, recovery, drain and replacement passed")
        print("SPIFFE deployment, async submission, job ownership, traces, deletion and audit passed")
