"""Common process lifetime, readiness and assertions for WAS integration tests."""
import json
import secrets
import subprocess
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path


def check(ok, detail):
    if not ok:
        raise AssertionError(detail)


def wait_for(predicate, timeout=10, interval=0.1):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(interval)
    raise TimeoutError(f"{predicate} did not succeed in {timeout}s")


def cli(endpoint, *args, via="-node", allowed=(), binary="target/was"):
    timeout = 15
    if "bench" in args or "bench-jobs" in args:
        timeout = 180
        flags = args[:args.index("bench" if "bench" in args else "bench-jobs")]
        if "-rate" in flags and "-n" in flags:
            rate = int(flags[flags.index("-rate") + 1])
            if rate > 0:
                n = int(flags[flags.index("-n") + 1])
                timeout += n / rate
                if "-burst-rate" in flags:
                    timeout += n / rate + n / int(flags[flags.index("-burst-rate") + 1])
    result = subprocess.run([binary, via, endpoint, *map(str, args)],
                            capture_output=True, text=True, timeout=timeout)
    if result.returncode:
        for code in allowed:
            if result.stderr.startswith(f"{code} "):
                return code
        # Hex-encoded request and expected output can each approach 128 KiB.
        command = [str(arg) if len(str(arg)) <= 128 else f"<{len(str(arg))} chars>" for arg in result.args]
        raise RuntimeError(f"{command}: {result.stderr[:4096]}")
    if args[0] in ("health", "metrics"):
        return result.stdout.strip()
    return json.loads(result.stdout)


def metric(endpoint, name, function):
    for line in cli(endpoint, "metrics").splitlines():
        if line.startswith("was_" + name + "_total{") and f'function="{function}"' in line:
            return int(line.split()[-1])
    raise AssertionError(f"missing {name} for {function}")


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            raise


class Cluster(ExitStack):
    def __init__(self, timeout=15):
        super().__init__()
        self.path = Path(self.enter_context(tempfile.TemporaryDirectory(dir="target")))
        self.prefix = "test-" + secrets.token_hex(5)
        self.processes = {}
        self.timeout = timeout

    def start(self, name, config, env=None, *, binaries=Path("target")):
        endpoint = "shm://" + self.prefix + "-" + name
        config = dict(config)
        if "nodes" in config:
            config["listen"] = endpoint
            binary = binaries / "was-scheduler"
        else:
            config["node"] = endpoint[6:]
            binary = binaries / "release" / "was-node"
        path = self.path / (name + ".json")
        path.write_text(json.dumps(config))
        log = path.with_suffix(".log")
        with log.open("w") as stream:
            process = subprocess.Popen([binary, path], stdout=stream, stderr=stream, env=env)
        self.callback(stop, process)
        self.processes[endpoint] = process

        def ready():
            if process.poll() is not None:
                raise RuntimeError(log.read_text())
            if "listening on " + endpoint in log.read_text():
                return cli(endpoint, "health", binary=binaries / "was") == "ok"

        wait_for(ready, self.timeout, 0.05)
        return endpoint

    def worker(self, name, example="examples/b.json", **options):
        config = json.loads(Path(example).read_text())
        config.update(options)
        return self.start(name, config)

    def router(self, *addresses, name="router", **options):
        return self.start(name, dict(nodes=[dict(address=a, capacity=1) for a in addresses], **options))

    def stop(self, endpoint):
        process = self.processes.pop(endpoint)
        stop(process)
        check(process.returncode == 0, f"{endpoint} exited with {process.returncode}")


def bench(endpoint, samples, route, via="-node"):
    result = cli(endpoint, "-expect", 43, "-n", samples, "bench", "inc", 42, via=via)
    print(json.dumps(dict(result, via=route)), flush=True)


def checked_bench(endpoint, samples, rate, function, abi, data, expected, *, start_ms=None, limit=8,
                  ipc_timing=False, burst_rate=None, budget_us=None):
    flags = ["-n", samples, "-abi", abi, "-expect", expected]
    local = endpoint.startswith("shm://")
    if rate:
        flags.extend(["-rate", rate, "-in-flight", limit])
        if local:
            flags.append("-preconnect")
    if start_ms is not None:
        flags.extend(["-start-at", start_ms])
    if ipc_timing:
        flags.append("-ipc-timing")
    if burst_rate:
        flags.extend(["-burst-rate", burst_rate])
    if budget_us:
        flags.extend(["-budget-us", budget_us])
    result = cli(endpoint, *flags, "bench", function, data)
    check(result["output_checked"] and result["abi"] == abi, result)
    check(result["client_peak_rss_bytes"] > 0 and result["client_cpu_seconds"] >= 0, result)
    if rate:
        counts = result["outcomes"]
        check(result["scheduled"] == sum(counts.values()) == samples * (3 if burst_rate else 1), result)
        check(counts["failed"] == counts["timeout"] == 0, result)
        if local:
            check(result["preconnect"]["attempts"] == limit, result)
            check(result["warmup_connect"]["attempts"] == result["load_connect"]["attempts"] == 0, result)
        else:
            check("preconnect" not in result and "load_connect" not in result, result)
    else:
        check(result["samples"] == samples, result)
    if not burst_rate:
        check_timings(result, abi, ipc_timing, budget_us)
        return result
    phases = result["phases"]
    check([p["phase"] for p in phases] == ["steady", "burst", "recovery"], result)
    offset = 0
    for row, offered in zip(phases, (rate, burst_rate, rate)):
        check(row["offset_ns"] == offset and row["offered_per_second"] == offered, row)
        check(row["duration_ns"] == samples * 1_000_000_000 // offered, row)
        offset += row["duration_ns"]
        check(row["scheduled"] == sum(row["outcomes"].values()) == samples, row)
        check_timings(row, abi, ipc_timing, budget_us)
    for key, value in counts.items():
        check(sum(p["outcomes"][key] for p in phases) == value, counts)
    recovery = result["recovery"]
    check((recovery["first_success_ns"] is not None) == (phases[2]["outcomes"]["ok"] > 0), recovery)
    if recovery["stable_ns"] is not None:
        check(recovery["stable_ns"] >= max(recovery["first_success_ns"], recovery["prior_drained_ns"]), recovery)
    if budget_us:
        check(recovery["budget_ns"] == budget_us * 1000, recovery)
        if recovery["budget_stable_ns"] is not None:
            check(recovery["budget_stable_ns"] >= max(recovery["first_success_ns"], recovery["prior_drained_ns"]), recovery)
            check(phases[2]["budget"]["on_time"] >= recovery["required_on_time"] * recovery["required_windows"], recovery)
    return result


def check_timings(result, abi, ipc_timing, budget_us):
    if "outcomes" in result:
        outcomes = result["outcomes"]
        check(("round_trip_ns" in result) == (outcomes["ok"] > 0), result)
        late = result["late_start_outcomes"]
        check(sum(late.values()) == result["late_starts"] and all(0 <= n <= outcomes[k] for k, n in late.items()), result)
        if abi != "raw":
            check(result["late_start_deadline_misses"] <= min(late["ok"], result["deadline_misses"]), result)
        check(("budget" in result) == bool(budget_us), result)
        if budget_us:
            b = result["budget"]
            check(b["limit_ns"] == budget_us * 1000 and b["on_time"] + b["missed"] == result["scheduled"], result)
            check(b["on_time"] + b["late_replies"] + b["worker_only_misses"] == outcomes["ok"], result)
            check(0 <= b["worker_only_misses"] <= result.get("deadline_misses", 0), result)
    if "round_trip_ns" in result:
        check(("execution_ns" in result) == (abi != "raw"), result)
        check(("ipc" in result) == ipc_timing, result)
        if ipc_timing:
            ipc = result["ipc"]
            calls = result["outcomes"]["ok"] if "outcomes" in result else result["samples"]
            check(0 <= ipc["empty_wake_calls"] <= ipc["parked_calls"] <= ipc["calls"] == calls, ipc)
            for key, value in ipc["parked_ns"].items():
                check(0 <= value <= ipc["wait_ns"][key] <= result["round_trip_ns"][key], ipc)
            rows = result["slowest_calls"]
            check(len(rows) == min(8, calls) and rows[0]["round_trip_ns"] == result["round_trip_ns"]["max"], rows)
            for row in rows:
                check(0 <= row["ipc_parked_ns"] <= row["ipc_wait_ns"] <= row["round_trip_ns"] - row["ipc_send_ns"], row)
                check(("execution_ns" in row) == ("worker_wait_ns" in row) == (abi != "raw"), row)


def raw(endpoint, name, data, error=None, via="-node"):
    result = subprocess.run(["target/was", via, endpoint, "-trace", "raw", name],
                            input=data, capture_output=True, timeout=15)
    if error is not None:
        check(result.returncode and not result.stdout and result.stderr.startswith(error), result)
    else:
        check(result.returncode == 0, result.stderr)
    return result.stdout


def resources(name):
    fields = {line.split("{", 1)[0]: line.rsplit(" ", 1)[1]
              for line in cli(name, "metrics").splitlines() if line.startswith("was_process_")}
    return float(fields["was_process_cpu_seconds_total"]), int(fields["was_process_peak_rss_bytes"])
