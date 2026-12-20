"""Mixed-build placement and exact generation checks through real IPC endpoints."""
import hashlib
import json
from pathlib import Path
import subprocess

from harness import Cluster, check, cli, wait_for


def digest(module):
    return hashlib.sha256(Path("target", module + ".wasm").read_bytes()).hexdigest()


def pin(info):
    return ["-build", info["sha256"], "-contract", info["contract_sha256"]]


def main():
    with Cluster() as c:
        router = c.router(name="dynamic", heartbeat_ttl_ms=60000)
        state = (c.path / "state").resolve()
        state.mkdir(mode=0o700)
        spec = {"name": "calc", "module": "target/increment.wasm", "class": "best_effort"}
        config = dict(functions=[spec], storage={"directory": str(state)},
                      scheduler=router, heartbeat_ms=30000)
        a = c.start("first", config)
        b = c.start("second", dict(functions=[spec], scheduler=router, heartbeat_ms=30000))
        original = cli(a, "describe", "calc")
        check(original["sha256"] == digest("increment"), original)
        contract = json.dumps(["was-contract-v1", "i32", None, False, False], separators=(",", ":"))
        check(original["contract_sha256"] == hashlib.sha256(contract.encode()).hexdigest(), original)

        def advertised(endpoint, name, info):
            # Each update must arrive before the next 30s periodic renewal.
            want = {key: info[key] for key in ("sha256", "contract_sha256")}
            wait_for(lambda: any(n["address"] == endpoint and n["builds"].get(name) == want
                                 for n in cli(router, "nodes")), timeout=5)

        advertised(a, "calc", original)
        advertised(b, "calc", original)
        new = cli(a, "-require-same-interface", "deploy", "calc", "target/square.wasm")
        check(new["sha256"] == digest("square") and
              new["contract_sha256"] == original["contract_sha256"], new)
        advertised(a, "calc", new)
        byte = cli(b, "-fuel", 3000000, "deploy", "echo", "target/upper.wasm")
        advertised(b, "echo", byte)
        wrong = dict(new, contract_sha256=byte["contract_sha256"])
        check(cli(a, *pin(wrong), "invoke", "calc", 6, allowed=[404]) == 404, wrong)
        check(cli(a, *pin(original), "invoke", "calc", 6, allowed=[404]) == 404, original)
        check(not cli(a, "traces"), "a build mismatch entered the guest")
        for via in ("-node", "-scheduler"):
            for info, host, value in ((new, a, 36), (original, b, 7)):
                result = cli(router, *pin(info), "invoke", "calc", 6, via=via)
                check(result["node"] == host[6:] and result["output"] == value, result)
            report = cli(router, "-build", new["sha256"], "-expect", 36, "-n", 8,
                         "bench", "calc", 6, via=via)
            check(report["output_checked"] and report["sha256"] == new["sha256"], report)
            check(cli(router, *pin(wrong), "invoke", "calc", 6, via=via, allowed=[404]) == 404, wrong)
            result = cli(router, *pin(byte), "call", "echo", "mixed", via=via)
            check(result["output_payload"] == "MIXED", result)
            data = bytes(range(256)) * 256
            result = subprocess.run(["target/was", via, router, *pin(byte), "-trace", "raw", "echo"],
                                    input=data, capture_output=True, timeout=15)
            check(not result.returncode and result.stdout == data.upper(), result.stderr)
        # Place a stale advertisement first. It claims the requested build
        # but now serves square. The second worker still serves increment.
        builds = {"calc": {k: original[k] for k in ("sha256", "contract_sha256")}}
        stale = c.start("stale", dict(nodes=[dict(address=w, capacity=1, functions=["calc"],
                                                     builds=builds) for w in (a, b)]))
        legacy = c.start("legacy", dict(nodes=[dict(address=a, capacity=1, functions=["calc"]),
                                                dict(address=b, capacity=1)]))
        before = len(cli(a, "traces"))
        for via in ("-node", "-scheduler"):
            result = cli(stale, *pin(original), "invoke", "calc", 8, via=via)
            check(result["node"] == b[6:] and result["output"] == 9, result)
            check(cli(legacy, *pin(new), "invoke", "calc", 6, via=via, allowed=[404]) == 404, via)
        check(len(cli(a, "traces")) == before, "stale or legacy route executed a mismatched guest")
        check(cli(legacy, "invoke", "calc", 6)["output"] == 36, "lost name-only compatibility")

        # Same bytes with a different state policy have a distinct contract.
        reused = cli(a, "-stateful", "deploy", "calc", "target/square.wasm")
        check(reused["sha256"] == new["sha256"] and reused["contract_sha256"] != new["contract_sha256"], reused)
        advertised(a, "calc", reused)
        check(cli(router, *pin(new), "invoke", "calc", 6, allowed=[404]) == 404, new)
        cli(a, "rollback", "calc", new["revision"])
        advertised(a, "calc", new)
        c.stop(a)
        c.stop(router)
        router = c.router(name="dynamic", heartbeat_ttl_ms=60000)
        a = c.start("first", config)
        advertised(a, "calc", new)
        check(cli(router, *pin(new), "invoke", "calc", 6)["output"] == 36, "lost build on recovery")
        cli(a, "delete", "calc")
        wait_for(lambda: any(n["address"] == a and n["builds"] == {} for n in cli(router, "nodes")))
    print("Mixed-build proxy, lease, raw input, stale placement, legacy inventory and recovery passed")


def full_roster():
    names = [f"f{i:063d}" for i in range(32)]
    builds = {name: {"sha256": "a" * 64, "contract_sha256": "b" * 64} for name in names}
    nodes = [dict(address=f"shm://slot-{i}", capacity=1, functions=names, builds=builds)
             for i in range(64)]
    with Cluster() as c:
        router = c.start("full", dict(nodes=nodes))
        snapshot = cli(router, "nodes")
        check(len(json.dumps(snapshot, separators=(",", ":"))) > (512 << 10) + 1024, "fixture too small")
        check(len(snapshot) == 64 and all(n["builds"] == builds for n in snapshot), "incomplete roster")
        cli(router, "drain", nodes[-1]["address"])
        check(cli(router, "nodes")[-1]["draining"], "lost last node in a large snapshot")
    print("Full worker inventory and drain visibility passed")


def retirement():
    with Cluster() as c:
        router = c.router(name="operator", heartbeat_ttl_ms=1500)
        worker = c.worker("retire", scheduler=router, heartbeat_ms=500)
        wait_for(lambda: cli(router, "nodes"))
        cli(router, "invoke", "inc", 4, via="-scheduler")
        draining = cli(router, "drain", worker)
        check(draining["draining"] and not draining["routing_drained"] and draining["lease_wait_ms"] > 0,
              draining)
        for via in ("-node", "-scheduler"):
            check(cli(router, "invoke", "inc", 4, via=via, allowed=[503]) == 503, "new work during drain")
        check(cli(router, "remove-worker", worker, allowed=[409]) == 409, "removed a live member")
        check(not cli(router, "resume", worker)["draining"], "failed to resume")
        check(cli(router, "invoke", "inc", 4)["output"] == 5, "no service after resume")
        cli(router, "drain", worker)
        c.stop(worker)
        wait_for(lambda: cli(router, "nodes")[0]["routing_drained"])
        wait_for(lambda: cli(router, "nodes")[0]["stale"])
        check(cli(router, "remove-worker", worker)["status"] == "removed", "removal failed")
        check(cli(router, "nodes") == [], "removed member still present")
    print("Scheduler drain, resume, lease expiry and guarded removal passed")


if __name__ == "__main__":
    main()
    full_roster()
    retirement()
