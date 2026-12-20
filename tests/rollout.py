"""Preview, interrupt and resume a standalone release against real durable workers."""
import json
import subprocess

from harness import Cluster, check, cli


def test_rollout():
    with Cluster() as c:
        def config(name, width):
            directory = (c.path / name).resolve()
            directory.mkdir(mode=0o700)
            return dict(storage=dict(directory=str(directory)), functions=[
                {"name": "calc", "module": "target/increment.wasm", "class": "best_effort",
                 "concurrency": width, "max_queue_us": 200000, "fuel": 100000}
            ])

        first, second = config("first", 2), config("second", 1)
        a = c.start("first", first)
        b = c.start("second", second)
        workers = [a, b]
        original = [cli(w, "describe", "calc") for w in workers]

        def run(plan=None, expected="36", module="target/square.wasm", targets=workers, fail=None, flags=()):
            args = ["target/was", "-nodes", ",".join(targets), "-expect", expected, *flags]
            if plan is not None:
                args.extend(["-apply-plan", plan["plan_id"]])
            args.extend(["rollout", "calc", module, "6"])
            result = subprocess.run(args, capture_output=True, text=True, timeout=30)
            if fail:
                check(result.returncode and fail in result.stderr, result)
            else:
                check(result.returncode == 0, result.stderr)
            return json.loads(result.stdout) if result.stdout else None

        def current():
            return [cli(w, "describe", "calc") for w in workers]

        def outputs():
            return [cli(w, "invoke", "calc", 6)["output"] for w in workers]

        plan = run()
        saved = c.path / "original.json"
        saved.write_text(json.dumps(plan))
        reconcile = ["-reconcile", saved]
        check(plan["total_slots"] == 3 and [w["slots"] for w in plan["workers"]] == [2, 1], plan)
        run(plan, flags=["-max-slots", "2"], fail="requires 3 active slots")
        run(plan, flags=reconcile, expected="99", fail="saved plan")
        run(plan, flags=reconcile, targets=[b, a], fail="target order")
        edited = c.path / "edited.json"
        edited.write_text(json.dumps(dict(plan, name="other")))
        run(plan, flags=["-reconcile", edited], fail="saved plan")
        check(plan["status"] == "preview" and current() == original, plan)
        check([t["address"] for t in plan["workers"]] == workers, plan)
        check(all(not cli(w, "traces") for w in workers), "preview invoked a guest")
        run(plan, targets=[b, a], fail="plan changed")
        run(plan, expected="99", fail="plan changed")
        run(plan, module="target/increment.wasm", fail="plan changed")
        run(targets=[a, a], fail="duplicate worker")
        check(current() == original, "plan mismatch changed the fleet")

        # A concurrent publication on the last target invalidates the plan
        # before the first target changes, even with identical module bytes.
        cli(b, "deploy", "calc", "target/increment.wasm")
        run(plan, fail="plan changed")
        run(plan, flags=reconcile, fail="unreviewed revision")
        check(current()[0] == original[0], "stale preview touched the canary")
        cli(b, "rollback", "calc", original[1]["revision"])

        # A bad probe stops progress and reports the exact rollback point.
        bad = run(expected="99")
        stopped = run(bad, expected="99", fail="differs from -expect")
        check(stopped["status"] == "halted" and outputs() == [36, 7], stopped)
        canary, pending = stopped["workers"]
        check(canary["status"] == "unverified" and pending["status"] == "pending", stopped)
        check(canary["previous_revision"] == original[0]["revision"] and
              canary["revision"] == current()[0]["revision"], canary)
        c.stop(a)
        check(c.start("first", first) == a, "address changed")
        check(outputs() == [36, 7], "partial rollout lost across restart")
        resume = run()
        check([t["action"] for t in resume["workers"]] == ["keep", "replace"], resume)
        completed = run(resume)
        check(completed["status"] == "complete" and outputs() == [36, 36], completed)
        for before, after, entry in zip(original, current(), completed["workers"]):
            check(entry["status"] == "verified" and
                  after == dict(before, revision=entry["revision"], sha256=completed["sha256"]), entry)
        check(len(cli(a, "revisions", "calc")) == 2, "resume deployed a duplicate revision")
        run(resume, fail="plan changed")

        # A fresh CLI process resumes from only the original plan, after a
        # worker restart. Reapplying it verifies without creating revisions.
        for w, info in zip(workers, original):
            cli(w, "rollback", "calc", info["revision"])
        partial = run(plan, flags=["-batch-size", "1", "-max-slots", "3"])
        check(partial["status"] == "partial" and outputs() == [36, 7], partial)
        c.stop(a)
        check(c.start("first", first) == a, "address changed")
        assessment = run(flags=reconcile)
        check(assessment["reconciled"] and assessment["plan_id"] == plan["plan_id"] and
              [w["action"] for w in assessment["workers"]] == ["keep", "replace"], assessment)
        result = run(plan, flags=reconcile)
        check(result["status"] == "complete" and outputs() == [36, 36], result)
        unchanged = current()
        check(all(w["action"] == "keep" for w in run(plan, flags=reconcile)["workers"]), result)
        check(current() == unchanged, "reconciliation changed an up-to-date replica")

        # The rollback point may already be the oldest of 16 revisions.
        for _ in range(13):
            cli(a, "deploy", "calc", "target/square.wasm")
        cli(a, "rollback", "calc", original[0]["revision"])
        plan = run(targets=[a])
        run(plan, targets=[a])
        history = cli(a, "revisions", "calc")
        check(len(history) == 16 and history[-1]["revision"] == original[0]["revision"], history)
        cli(a, "rollback", "calc", original[0]["revision"])
        check(outputs() == [7, 36], "canary rollback did not restore the old artifact")
        incompatible = run(module="target/upper.wasm")
        denied = run(incompatible, module="target/upper.wasm", fail="412")
        check(denied["workers"][0]["status"] == "rejected", denied)
        check(outputs() == [7, 36], "incompatible artifact became active")
        cli(a, "-stateful", "deploy", "calc", "target/increment.wasm")
        run(fail="stateless")
    print("Rollout preview, drift, canary stop, slot limits, restart, reconciliation and rollback passed")


if __name__ == "__main__":
    test_rollout()
