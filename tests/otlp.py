"""Exercise the worker's bounded OTLP output with disposable loopback collectors."""
import argparse
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import threading
import time

from harness import Cluster, check, cli, resources, wait_for


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def log_message(self, *args):
        pass

    def do_POST(self):
        data = self.rfile.read(int(self.headers["Content-Length"]))
        server = self.server
        mode = server.mode
        if server.capture:
            server.requests.append((self.path, self.headers["Content-Type"], data))
        if mode == "blocked":
            server.blocked.set()
            server.release.wait(5)
            self.close_connection = True
            return
        body = b"{}"
        if mode == "partial":
            body = b'{"partialSuccess":{"rejectedSpans":"1"}}'
        if mode == "oversize":
            body = b" " * 16384 + body
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


@contextmanager
def collector(capture=True):
    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        server.mode = "healthy"
        server.capture = capture
        server.requests = []
        server.blocked = threading.Event()
        server.release = threading.Event()
        thread = threading.Thread(target=server.serve_forever, args=(0.025,), daemon=True)
        thread.start()
        try:
            yield server
        finally:
            server.release.set()
            server.shutdown()
            thread.join(2)


def environment(server, tenant):
    return dict(os.environ, WAS_OTLP_ADDR=f"127.0.0.1:{server.server_port}", WAS_OTLP_TENANT=tenant)


def counters(worker, signal="spans"):
    values = {}
    for line in cli(worker, "metrics").splitlines():
        if line.startswith("was_export_"):
            check("trace_id" not in line and "invocation" not in line, line)
            if 'signal=' not in line or f'signal="{signal}"' in line:
                key = line.split("{")[0][len("was_export_"):]
                values[key] = int(line.split()[-1])
    return values


def records(server, tenant, worker):
    result = {"logs": [], "traces": []}
    for path, content_type, data in server.requests.copy():
        check(content_type == "application/json" and path in ("/v1/traces", "/v1/logs"), path)
        for secret in (b"reading outside limits", b"secret-value", b"readings", b"outside", b"sensor"):
            check(secret not in data, "unexpected unredacted input, output or message")
        key = "Spans" if path == "/v1/traces" else "Logs"
        resource, = json.loads(data)["resource" + key]
        attrs = {a["key"]: a["value"]["stringValue"] for a in resource["resource"]["attributes"]}
        check(attrs["service.namespace"] == tenant and attrs["was.node"] == worker[6:], attrs)
        group, = resource["scope" + key]
        events = group["spans" if key == "Spans" else "logRecords"]
        check(1 <= len(events) <= 128, len(events))
        result[path[4:]].extend(events)
    return result


def guest_logs():
    config = json.loads(Path("tests/fixtures/structured.json").read_text())
    config["functions"][0].update(env={"KEY": "secret-value"}, capabilities=["env"])
    batch = Path("control/cmd/was/templates/telemetry/input.json").read_text().strip()
    with collector() as one, collector() as two, Cluster() as c:
        config_a = environment(one, "north")
        output = c.path / "private.jsonl"
        config_a["WAS_LOG_FILE"] = str(output)
        a = c.start("first", config, config_a)
        b = c.start("second", config, environment(two, "south"))
        traced = cli(a, "-trace", "call", "summary", batch)
        untraced = cli(b, "call", "summary", batch)
        for server, tenant, worker, call in ((one, "north", a, traced), (two, "south", b, untraced)):
            wait_for(lambda: counters(worker, "logs")["sent_total"] == 1)
            wait_for(lambda: counters(worker)["sent_total"] == 1)
            result = records(server, tenant, worker)
            log, = result["logs"]
            span, = result["traces"]
            check(log["body"]["stringValue"] == "[redacted]" and log["severityText"] == "warn", log)
            for key, width in (("traceId", 32), ("spanId", 16)):
                check(len(span[key]) == width and log[key] == span[key] and int(log[key], 16), log)
            check(span["name"] == "summary" and span["status"]["code"] == 0, span)
            start, end = int(span["startTimeUnixNano"]), int(span["endTimeUnixNano"])
            check(start <= int(log["timeUnixNano"]) <= end and end - start == call["elapsed_ns"], span)
            ids = [attr["value"]["stringValue"] for event in (span, log)
                   for attr in event["attributes"] if attr["key"] == "was.invocation.id"]
            check(ids == [str(call["id"])] * 2, ids)
            if worker == a:
                check(log["traceId"] == traced["trace_id"], log)
                check(len(span["parentSpanId"]) == 16 and int(span["parentSpanId"], 16) and
                      span["parentSpanId"] != span["spanId"], span)
            else:
                check(log["traceId"] != traced["trace_id"] and not untraced.get("trace_id"), log)
                check("parentSpanId" not in span, span)
        c.stop(a)
        check("reading outside limits" in output.read_text(), "lost independent local logging")
    print("OTLP log redaction, trace and span correlation, local output and tenant separation passed")


def inc():
    return dict(functions=[{"name": "inc", "module": "target/increment.wasm", "class": "best_effort"}])


def outages():
    with collector() as server, Cluster() as c:
        worker = c.start("remote", inc(), environment(server, "west"))
        check(counters(worker)["queue_capacity"] == 1024, counters(worker))
        server.mode = "partial"
        cli(worker, "invoke", "inc", 41)
        wait_for(lambda: counters(worker)["collector_drops_total"] == 1)
        check(not counters(worker)["sent_total"], "counted a rejected span as sent")
        server.mode = "oversize"
        cli(worker, "invoke", "inc", 41)
        wait_for(lambda: counters(worker)["failures_total"] == 1)
        time.sleep(0.3)  # allow the per-signal cooldown to elapse
        server.mode = "blocked"
        cli(worker, "invoke", "inc", 41)
        check(server.blocked.wait(3), "collector did not receive request")
        bench = cli(worker, "-expect", 42, "-n", 3000, "bench", "inc", 41)
        check(bench["output_checked"], bench)
        wait_for(lambda: counters(worker)["failures_total"] >= 2)
        server.mode = "healthy"

        def accounted():
            values = counters(worker)
            total = sum(values[key] for key in ("sent_total", "queue_drops_total", "collector_drops_total"))
            return values if total == 3004 else None  # three single calls and a benchmark warm-up

        stats = wait_for(accounted)
        check(stats["queue_depth"] == 0 and stats["collector_drops_total"] >= 3, stats)
        time.sleep(0.3)
        cli(worker, "deploy", "calc", "target/square.wasm")
        check(cli(worker, "invoke", "calc", 6)["output"] == 36, "recovery failed")
        wait_for(lambda: counters(worker)["sent_total"] == stats["sent_total"] + 1)
        spans = records(server, "west", worker)["traces"]
        check(spans[-1]["name"] == "calc", spans[-1])
        check(len({s["spanId"] for s in spans}) == len(spans), "replayed an uncertain batch")
        server.blocked.clear()
        server.mode = "blocked"
        cli(worker, "invoke", "calc", 6)
        check(server.blocked.wait(3), "no in-flight request")
        start = time.monotonic()
        c.stop(worker)
        check(time.monotonic() - start < 3, "collector blocked shutdown")
    print("OTLP partial rejection, oversized reply, stalled receiver, accounting, recovery and shutdown passed")


def measure(samples, modes=("disabled", "healthy", "blocked"), binaries=Path("target")):
    for mode in modes:
        with collector(capture=False) as server, Cluster() as c:
            server.mode = mode
            env = environment(server, "bench") if mode != "disabled" else None
            worker = c.start("measured", inc(), env, binaries=binaries)
            cpu, _ = resources(worker)
            report = cli(worker, "-expect", 42, "-n", samples, "bench", "inc", 41)
            check(report["output_checked"], report)

            def settled():
                values = counters(worker)
                if mode == "disabled":
                    check(not values, values)
                    return True
                total = sum(values[k] for k in ("sent_total", "queue_drops_total", "collector_drops_total"))
                return total == samples + 1

            wait_for(settled)
            end_cpu, peak = resources(worker)
            print(json.dumps(dict(mode=mode, report=report, counters=counters(worker),
                                  worker_cpu_seconds=round(end_cpu - cpu, 6), peak_rss_bytes=peak)), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", type=int)
    args = parser.parse_args()
    if args.samples:
        measure(args.samples)
    else:
        guest_logs()
        outages()
