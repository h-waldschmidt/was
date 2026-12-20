"""Check the generated contract, guest SDK and resident memory under repeated batches."""
import json
import os
from pathlib import Path
import subprocess

from harness import Cluster, check, cli, resources


def rss_kib(process):
    return int(subprocess.check_output(["ps", "-o", "rss=", "-p", str(process.pid)]))


def main():
    with Cluster() as cluster:
        log = cluster.path / "events.jsonl"
        cfg = json.loads(Path("tests/fixtures/structured.json").read_text())
        name = cluster.start("typed", cfg, dict(os.environ, WAS_LOG_FILE=str(log)))
        info, = cli(name, "list")
        check(info == cli(name, "describe", "summary"), "inconsistent function metadata")
        contract = info["schema"]
        check(set(contract["input"]["required"]) == {"sensor", "readings", "limits"}, info)
        check({"outside", "trace_id"} <= contract["output"]["properties"].keys(), info)
        batch = Path("control/cmd/was/templates/telemetry/input.json").read_text().strip()
        for invalid in ["{}", "not JSON", batch.replace("15,21", "true,21"), batch.replace("18", "48")]:
            check(cli(name, "call", "summary", invalid, allowed=[422]) == 422, invalid)
        event = cli(name, "-trace", "call", "summary", batch)
        summary = json.loads(event["output_payload"])
        check(summary == dict(sensor=17, sum=91, outside=2, invocation=event["id"], trace_id=event["trace_id"]), event)
        untraced = cli(name, "call", "summary", batch)
        check("trace_id" not in json.loads(untraced["output_payload"]), untraced)
        cpu, peak = resources(name)
        report = cli(name, "-abi", "bytes", "-rate", 250, "-n", 250, "bench", "summary", batch)
        after_cpu, after_peak = resources(name)
        check(after_cpu > cpu and after_peak >= peak > 0, (cpu, after_cpu, peak, after_peak))
        report.update(worker_cpu_seconds=round(after_cpu - cpu, 6), worker_peak_rss_bytes=after_peak)
        print(json.dumps(report))
        check(report["outcomes"]["ok"] > 0 and sum(report["outcomes"].values()) == 250, report)
        process = cluster.processes[name]
        samples = []
        for count in (500, 2000, 2000, 2000):
            stats = json.loads(subprocess.check_output(
                ["target/was-connector", "-target", name, "-function", "summary"],
                input=(batch + "\n") * count, text=True, timeout=60))
            check(stats["acked"] == count, stats)
            samples.append(rss_kib(process))
        cluster.stop(name)
        records = [json.loads(line) for line in log.read_text().splitlines()]
        check(any(r["id"] == event["id"] and r.get("trace_id") == event["trace_id"]
                  and r.get("level") == "warn" and r.get("message") == "reading outside limits"
                  for r in records), "missing guest log")
        # Check the operator threshold on a new worker. The guest still sees
        # the trace, and the per-call record is independent of the guest log.
        filtered = cluster.path / "filtered.jsonl"
        worker = cluster.start("filtered", cfg, dict(os.environ, WAS_LOG_FILE=str(filtered),
                                                     WAS_GUEST_LOG_LEVEL="error"))
        check(cli(worker, "-require-same-interface", "deploy", "summary", "target/upper.wasm",
                  allowed=[412]) == 412, "removed the declared byte schema")
        cli(worker, "-require-same-interface", "deploy", "summary", "target/telemetry.wasm")
        proxied = cli(cluster.router(worker), "-trace", "call", "summary", batch)
        check(json.loads(proxied["output_payload"])["trace_id"] == proxied["trace_id"], proxied)
        cluster.stop(worker)
        lines = [json.loads(line) for line in filtered.read_text().splitlines()]
        check(len(lines) == 1 and lines[0].get("trace_id") == proxied["trace_id"]
              and lines[0].get("status") == "ok" and "message" not in lines[0], lines)
        growth = max(samples) - samples[0]
        print(json.dumps(dict(calls=6500, worker_rss_kib=samples, growth_kib=growth)))
        check(growth <= int(os.getenv("RSS_GROWTH_KIB", "16384")), "worker RSS growth exceeds budget")


if __name__ == "__main__":
    main()
