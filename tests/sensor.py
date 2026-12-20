"""Exercise a real Rust component through the same routes as core modules."""
import argparse
import json
import subprocess
from pathlib import Path

from harness import Cluster, check, checked_bench, cli, raw, metric, resources

# MessagePack golden vectors pin the field order independently of the worker.
BATCH = bytes.fromhex("93 11 94 0f 15 18 1f 92 12 1c")
SUMMARY = bytes.fromhex("81 a2 6f 6b 93 11 02 5b")
REVERSED = bytes.fromhex("81 a3 65 72 72 af") + b"reversed-limits"


def vectors():
    text = Path("examples/sensor-summary/input.json").read_text().strip()
    expected = '{"ok":{"sensor":17,"outside":2,"sum":91}}'
    # Same values with wider integer encodings isolate input size. The
    # reversed range changes the result variant with the same input length.
    wide = ("93 ce00000011 94 d20000000f d200000015 d200000018 d20000001f "
            "92 d200000012 d20000001c")
    return [
        ("ok", "wit", text, expected),
        ("wide", "wit", text + " " * 2048, expected),
        ("err", "wit", text.replace("18", "48"), '{"err":"reversed-limits"}'),
        ("ok", "raw", BATCH.hex(), SUMMARY.hex()),
        ("wide", "raw", bytes.fromhex(wide).hex(), SUMMARY.hex()),
        ("err", "raw", (BATCH[:-2] + b"\x30\x1c").hex(), REVERSED.hex()),
    ]


def measure(worker, proxy, samples, rate):
    for route, endpoint in (("direct", worker), ("proxy", proxy)):
        for case, abi, data, expected in vectors():
            before, _ = resources(worker)
            if route == "proxy":
                proxy_before, _ = resources(proxy)
            report = checked_bench(endpoint, samples, rate, "summary", abi, data, expected)
            after, peak = resources(worker)
            if route == "proxy":
                cpu, rss = resources(proxy)
                report.update(proxy_cpu_seconds=round(cpu-proxy_before, 6), proxy_peak_rss_bytes=rss)
            size = bytes.fromhex if abi == "raw" else str.encode
            report.update(via=route, case=case, encoding="msgpack" if abi == "raw" else "json",
                          input_bytes=len(size(data)), output_bytes=len(size(expected)),
                          worker_cpu_seconds=round(after-before, 6), worker_peak_rss_bytes=peak)
            print(json.dumps(report), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", type=int)
    parser.add_argument("--rate", type=int, default=0)
    args = parser.parse_args()
    text = Path("examples/sensor-summary/input.json").read_text().strip()
    with Cluster() as cluster:
        if args.samples is not None:
            worker = cluster.worker("sensor", "examples/sensor-summary/worker.json")
            measure(worker, cluster.router(worker), args.samples, args.rate)
            return
        directory = cluster.path.resolve() / "state"
        directory.mkdir(mode=0o700)
        storage = dict(directory=str(directory))
        worker = cluster.worker("sensor", "examples/sensor-summary/worker.json", storage=storage)
        check(cli(worker, "-stateful", "deploy", "summary", "target/sensor-summary.wasm",
                  allowed=[422]) == 422, "component allowed state retention")
        info = cli(worker, "describe", "summary")
        check(info["stateful"] is False, info)
        check(info["abi"] == "wit" and info["schema"]["export"] == "summarize", info)
        fields = info["schema"]["input"]["record"]
        check([field["name"] for field in fields] == ["sensor", "readings", "limits"], fields)
        for endpoint in (worker, cluster.router(worker)):
            for bad in (b"", BATCH[:-1], BATCH + b"\x00", text.encode(), b"\x93" * 100):
                raw(endpoint, "summary", bad, b"422 ")
            check(raw(endpoint, "summary", BATCH) == SUMMARY, "MessagePack response")
            result = cli(endpoint, "-trace", "call", "summary", text)
            check(json.loads(result["output_payload"]) == {"ok": dict(sensor=17, sum=91, outside=2)}, result)
            error = cli(endpoint, "call", "summary", text.replace("18", "48"))
            check(json.loads(error["output_payload"]) == {"err": "reversed-limits"}, error)
        for bad in ("{}", text.replace("17", "-1"), text.replace("15", "2147483648"),
                    text.replace("15,", ""), text.replace("15", "true"), text.replace("17", "17.0")):
            check(cli(worker, "call", "summary", bad, allowed=[422]) == 422, bad)
        check(metric(worker, "traps", "summary") == 0, "input errors counted as traps")
        check(metric(worker, "invalid_inputs", "summary") == 16, "missing input errors")
        check(any(t.get("trace_id") == result["trace_id"] for t in cli(worker, "traces")), "missing trace")
        # A custom section changes artifact identity without changing the
        # component contract. Check a real replacement and a typed probe.
        candidate = cluster.path / "candidate.wasm"
        candidate.write_bytes(Path("target/sensor-summary.wasm").read_bytes() + b"\x00\x06\x05build")
        expected = '{"ok":{"sum":91,"sensor":17,"outside":2}}'
        args = ["-expect", expected, "rollout", "summary", candidate, text]
        plan = cli(worker, *args, via="-nodes")
        applied = cli(worker, "-apply-plan", plan["plan_id"], *args, via="-nodes")
        entry, = applied["workers"]
        check(entry["action"] == "replace" and entry["status"] == "verified" and
              entry["revision"] != info["revision"], applied)
        cli(worker, "deploy", "summary", "target/increment.wasm")
        check(cli(worker, "invoke", "summary", 1)["output"] == 2, "core replacement")
        deployed = cli(worker, "-concurrency", 2, "deploy", "summary", "target/sensor-summary.wasm")
        check(deployed["abi"] == "wit", deployed)
        invalid = cluster.path / "invalid.wasm"
        invalid.write_bytes(b"\x00asm\x0d\x00\x01\x00")
        check(cli(worker, "deploy", "summary", invalid, allowed=[422]) == 422, "missing export accepted")
        check(raw(worker, "summary", BATCH) == SUMMARY, "failed replacement broke active component")
        subprocess.run([Path("target/was").resolve(), "-abi", "wit", "init", "add"],
                       cwd=cluster.path, check=True)
        project = cluster.path / "add"
        subprocess.run(["make", "-C", project], check=True, timeout=180)
        artifact = project / "target/wasm32-wasip2/release/add.wasm"
        check(cli(worker, "-require-same-interface", "deploy", "summary", artifact, allowed=[412]) == 412,
              "WIT contract change accepted")
        check(cli(worker, "describe", "summary")["revision"] == deployed["revision"], "failed guard changed revision")
        deployed = cli(worker, "-if-revision", deployed["revision"], "-require-same-interface",
                       "deploy", "summary", "target/sensor-summary.wasm")
        cli(worker, "deploy", "add", artifact)
        pair = (project / "input.json").read_text()
        check(cli(worker, "call", "add", pair)["output_payload"] == "42", "generated WIT guest")
        cluster.stop(worker)
        worker = cluster.start("sensor", dict(functions=[], storage=storage))
        check(cli(worker, "describe", "summary")["revision"] == deployed["revision"], "wrong WIT revision")
        check(raw(worker, "summary", BATCH) == SUMMARY, "restored WIT MessagePack")
        check(cli(worker, "call", "add", pair)["output_payload"] == "42", "restored WIT JSON")
        print("WIT startup, proxy, typed errors, validation, live replacement and recovery passed")


if __name__ == "__main__":
    main()
