"""Crash, rollback and backup tests for the standalone SQLite worker."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import sqlite3
import subprocess
import time
from uuid import UUID

from harness import Cluster, check, cli, wait_for

BIN = "target/release/was-node"
INC = "target/increment.wasm"
SQUARE = "target/square.wasm"


def crash(cluster, worker):
    proc = cluster.processes.pop(worker)
    proc.kill()
    check(proc.wait(timeout=10) < 0, "expected process kill")


def run_worker(*args, expected_error=None):
    run = subprocess.run([BIN, *args], text=True, capture_output=True, timeout=15)
    if expected_error is None:
        check(run.returncode == 0, run.stderr)
    else:
        check(run.returncode != 0 and expected_error in run.stderr, run.stderr)


def private(path):
    path.mkdir(mode=0o700)
    return path.resolve()


def conditional_deployments(c):
    state = private(c.path / "conditional")
    config = dict(storage=dict(directory=str(state)), functions=[])
    worker = c.start("conditional", config)
    check(cli(worker, "-require-same-interface", "deploy", "calc", INC, allowed=[412]) == 412,
          "matched a missing interface")
    first = cli(worker, "-create-only", "deploy", "calc", INC)["revision"]
    check(cli(worker, "-create-only", "deploy", "calc", SQUARE, allowed=[412]) == 412,
          "overwrote a function in create-only mode")
    for opts, module in (([], "target/upper.wasm"), (["-stateful"], INC)):
        check(cli(worker, "-require-same-interface", *opts, "deploy", "calc", module, allowed=[412]) == 412,
              "incompatible update")

    def replace(module):
        return cli(worker, "-if-revision", first, "-require-same-interface", "deploy", "calc", module, allowed=[412])

    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(replace, [INC, SQUARE]))
    check(results.count(412) == 1, results)
    winner = results[1] if results[0] == 412 else results[0]
    expected = 36 if results[0] == 412 else 7
    c.stop(worker)
    worker = c.start("conditional", config)
    check(replace(INC) == 412, "stale update succeeded after restart")
    history = cli(worker, "revisions", "calc")
    check([r["revision"] for r in history] == [winner["revision"], first], history)
    check(cli(worker, "invoke", "calc", 6)["output"] == expected, "wrong revision after restart")
    cli(worker, "deploy", "plain", "target/upper.wasm")
    check(cli(worker, "-require-same-interface", "deploy", "plain", "target/upper.wasm", allowed=[412]) == 412,
          "assumed schema compatibility for untyped bytes")
    c.stop(worker)
    print("Conditional creation, interface checks and concurrent revision replacement passed", flush=True)


def deployments(c):
    root = c.path.resolve()
    state = private(root / "state")
    module = root / "initial.wasm"
    module.write_bytes(Path(INC).read_bytes())
    config = dict(storage=dict(directory=str(state)), functions=[
        {"name": "calc", "module": str(module), "class": "best_effort"}])
    worker = c.start("durable", config)
    original = cli(worker, "describe", "calc")["revision"]
    check(UUID(original).version == 4, original)
    module.unlink()
    run_worker(root / "durable.json", expected_error="state directory already in use")
    check(cli(worker, "-max-queue-us", 0, "deploy", "calc", SQUARE, allowed=[400]) == 400,
          "accepted zero queue limit")
    changed = cli(worker, "-max-queue-us", 10000000, "deploy", "calc", SQUARE)["revision"]
    check(changed != original, "revision was reused")
    bad = root / "bad.wasm"
    bad.write_bytes(b"bad")
    check(cli(worker, "deploy", "calc", bad, allowed=[422]) == 422, "invalid module accepted")
    check(cli(worker, "invoke", "calc", 6)["output"] == 36, "bad deployment replaced active")
    crash(c, worker)
    edited = json.loads((root / "durable.json").read_text())
    edited["functions"][0]["module"] = SQUARE
    (root / "changed.json").write_text(json.dumps(edited))
    run_worker(root / "changed.json", expected_error="seed functions changed")
    worker = c.start("durable", config)
    check(cli(worker, "invoke", "calc", 6)["output"] == 36, "lost active revision")
    check(cli(worker, "describe", "calc")["max_queue_us"] == 10000000, "lost queue limit")
    history = cli(worker, "revisions", "calc")
    check([r["revision"] for r in history] == [changed, original], history)
    check([r["active"] for r in history] == [True, False], history)
    check(cli(worker, "rollback", "other", original, allowed=[404]) == 404, "cross-function rollback")
    check(cli(worker, "rollback", "calc", original)["revision"] == original, "rollback failed")
    check("max_queue_us" not in cli(worker, "describe", "calc"), "retained stale queue limit")
    check(cli(worker, "invoke", "calc", 6)["output"] == 7, "wrong rolled back code")
    cli(worker, "deploy", "copy", INC)
    check(sql(state, "SELECT COUNT(*) FROM modules") == [(2,)], "module deduplication")
    backup = root / "snapshot.sqlite3"
    run_worker("backup", state, backup)
    run_worker("backup", state, backup, expected_error="destination already exists")
    cli(worker, "delete", "calc")
    crash(c, worker)
    worker = c.start("durable", config)
    check(cli(worker, "invoke", "calc", 6, allowed=[404]) == 404, "deleted seed resurrected")
    cli(worker, "rollback", "calc", changed)
    check(cli(worker, "invoke", "calc", 6)["output"] == 36, "cannot roll back deletion")
    c.stop(worker)
    restored = private(root / "restored")
    run_worker("restore", backup, restored)
    run_worker("restore", backup, restored, expected_error="empty directory")
    config["storage"]["directory"] = str(restored)
    worker = c.start("durable", config)
    check(cli(worker, "invoke", "calc", 6)["output"] == 7, "backup did not preserve active code")
    c.stop(worker)
    sql(restored, "UPDATE modules SET bytes=x'00010203'")
    run_worker(root / "durable.json", expected_error="stored module digest mismatch")
    run_worker("backup", restored, root / "bad.db", expected_error="stored module digest mismatch")
    check(not (root / "bad.db").exists(), "published corrupt backup")
    print("Revision recovery, rollback, delete, backup, restore and corruption checks passed", flush=True)


def sql(directory, statement):
    db = sqlite3.connect(directory / "state.sqlite3")
    try:
        with db:
            return db.execute(statement).fetchall()
    finally:
        db.close()


def startup(c):
    root = c.path.resolve()
    path = root / "bootstrap.json"
    state = private(root / "bootstrap")
    cfg = dict(storage=dict(directory=str(state)), functions=[
        {"name": "inc", "module": INC, "class": "best_effort"},
        {"name": "missing", "module": str(root / "missing.wasm"), "class": "best_effort"}])

    def reject(expected):
        path.write_text(json.dumps(dict(cfg, node=c.prefix + "-bootstrap")))
        run_worker(path, expected_error=expected)

    state.chmod(0o755)
    reject("must be private")
    state.chmod(0o700)
    cfg["storage"]["job_ttl_secs"] = 0
    reject("job_ttl_secs")
    cfg["storage"].pop("job_ttl_secs")
    reject("missing.wasm")
    check(sql(state, "SELECT ready FROM metadata") == [(0,)], "partial bootstrap committed")
    check(sql(state, "SELECT count(*) FROM active") == [(0,)], "published incomplete registry")
    cfg["functions"].pop()
    worker = c.start("bootstrap", cfg)
    check(cli(worker, "invoke", "inc", 4)["output"] == 5, "bootstrap could not resume")
    revision = cli(worker, "describe", "inc")["revision"]
    c.stop(worker)
    sql(state, "PRAGMA user_version=999")
    reject("unsupported or missing worker state schema")
    check(sql(state, "PRAGMA user_version") == [(999,)], "unknown schema overwritten")
    state.joinpath("state.sqlite3").unlink()
    reject("missing database")
    worker = c.start("volatile", dict(functions=cfg["functions"]))
    check("revision" not in cli(worker, "describe", "inc"), "in-memory revision advertised")
    check(cli(worker, "revisions", "inc", allowed=[409]) == 409, "in-memory history enabled")
    check(cli(worker, "rollback", "inc", revision, allowed=[409]) == 409, "in-memory rollback enabled")
    c.stop(worker)
    print("Private directory, incomplete bootstrap, expiry configuration and missing state checks passed", flush=True)


def jobs(c):
    root = c.path.resolve()
    state = private(root / "jobs")
    config = dict(storage=dict(directory=str(state)), functions=[])
    w = c.start("jobs", config)
    rev = cli(w, "deploy", "inc", INC)["revision"]
    old = cli(w, "-trace", "async", "inc", 41)
    check(old["revision"] == rev, old)
    wait_for(lambda: cli(w, "-wait-ms", 1000, "job", old["job_id"]).get("output") == 42)
    saved = cli(w, "job", old["job_id"])
    check(saved["trace_id"] == old["trace_id"] and saved["expires_ms"] > time.time() * 1000, saved)
    cli(w, "deploy", "inc", SQUARE)
    crash(c, w)
    w = c.start("jobs", config)
    check(cli(w, "job", old["job_id"]) == saved, "completed result changed after restart")
    new = cli(w, "async", "inc", 5)
    check(new["job_id"] != old["job_id"] and new["revision"] != rev, new)
    wait_for(lambda: cli(w, "job", new["job_id"]).get("output") == 25)
    backup = root / "jobs.sqlite3"
    run_worker("backup", state, backup)
    # A failed admission cannot dispatch a guest.
    attempted = len(cli(w, "traces"))
    sql(state, """CREATE TRIGGER reject_job BEFORE INSERT ON jobs
              BEGIN SELECT RAISE(ABORT, 'admission failed'); END""")
    check(cli(w, "async", "inc", 11, allowed=[503]) == 503, "failed admission acknowledged")
    check(len(cli(w, "traces")) == attempted, "failed admission reached the guest")
    sql(state, "DROP TRIGGER reject_job")
    # Simulate the worst crash window. The execution finished, but its result
    # could not be committed. Only the original queued record may survive.
    sql(state, """CREATE TRIGGER reject_result BEFORE INSERT ON jobs
              WHEN NEW.expires_ms IS NOT NULL BEGIN SELECT RAISE(ABORT, 'commit failed'); END""")
    pending = cli(w, "async", "inc", 7)
    wait_for(lambda: cli(w, "-wait-ms", 1000, "job", pending["job_id"], allowed=[503]) == 503)
    check(any(t.get("output") == 49 for t in cli(w, "traces")), "guest did not run")
    check(cli(w, "invoke", "inc", 4)["output"] == 16, "journal failure stopped ordinary calls")
    crash(c, w)
    sql(state, "DROP TRIGGER reject_result")
    w = c.start("jobs", config)
    interrupted = cli(w, "job", pending["job_id"])
    check(interrupted["status"] == "interrupted" and "output" not in interrupted, interrupted)
    check(not cli(w, "traces"), "interrupted job replayed")
    c.stop(w)
    w = c.start("jobs", config)
    check(cli(w, "job", pending["job_id"]) == interrupted, "interrupted TTL reset")
    c.stop(w)
    copy = private(root / "restored-jobs")
    run_worker("restore", backup, copy)
    config["storage"]["directory"] = str(copy)
    w = c.start("jobs", config)
    check(cli(w, "job", old["job_id"]) == saved, "restored wrong job")
    check(cli(w, "job", pending["job_id"], allowed=[404]) == 404, "future job ID resolved in backup")
    c.stop(w)
    config["storage"].update(directory=str(private(root / "expiry")), job_ttl_secs=1)
    w = c.start("expiry", config)
    cli(w, "deploy", "inc", INC)
    job = cli(w, "async", "inc", 1)["job_id"]
    wait_for(lambda: cli(w, "job", job).get("output") == 2)
    wait_for(lambda: cli(w, "job", job, allowed=[404]) == 404)
    c.stop(w)
    w = c.start("expiry", config)
    check(cli(w, "job", job, allowed=[404]) == 404, "expired ID resurrected")
    check(sql(root / "expiry", "SELECT COUNT(*) FROM jobs") == [(0,)], "expired job was retained")
    c.stop(w)
    print("Job recovery, failed writes, interruption without replay, UUID and expiry checks passed", flush=True)


def faults(c):
    root = c.path.resolve()
    state = private(root / "faults")
    config = dict(storage=dict(directory=str(state)), functions=[])
    w = c.start("faults", config)
    rev = cli(w, "deploy", "inc", INC)["revision"]
    for table in ("modules", "revisions", "active"):
        sql(state, f"""CREATE TRIGGER fault BEFORE INSERT ON {table}
                BEGIN SELECT RAISE(ABORT, 'deployment failed'); END""")
        check(cli(w, "deploy", "inc", SQUARE, allowed=[500]) == 500, table)
        sql(state, "DROP TRIGGER fault")
        check(cli(w, "invoke", "inc", 3)["output"] == 4, "failed update reached registry")
        check(sql(state, "SELECT COUNT(*) FROM modules") == [(1,)], "unreferenced module committed")
        check(len(cli(w, "revisions", "inc")) == 1, "failed revision left history")
    sql(state, """CREATE TRIGGER fault BEFORE DELETE ON active
              BEGIN SELECT RAISE(ABORT, 'deletion failed'); END""")
    check(cli(w, "delete", "inc", allowed=[500]) == 500, "failed delete acknowledged")
    sql(state, "DROP TRIGGER fault")
    db = sqlite3.connect(state / "state.sqlite3")
    try:
        db.execute("BEGIN IMMEDIATE")
        proc = subprocess.Popen(["target/was", "-node", w, "deploy", "inc", SQUARE],
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        try:
            time.sleep(.10)
            check(proc.poll() is None, "expected deployment to wait for database")
            check(cli(w, "invoke", "inc", 4)["output"] == 5, "blocked writer stalled invocation")
            crash(c, w)
            check(proc.wait(timeout=12) != 0, "uncommitted deployment acknowledged")
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.communicate()
    finally:
        db.close()
    w = c.start("faults", config)
    check(cli(w, "describe", "inc")["revision"] == rev, "interrupted publish replaced the original")
    for _ in range(17):
        cli(w, "deploy", "inc", SQUARE)
    check(len(cli(w, "revisions", "inc")) == 16, "unbounded retention")
    check(cli(w, "rollback", "inc", rev, allowed=[404]) == 404, "expired revision accepted")
    check(sql(state, "SELECT COUNT(*) FROM modules") == [(1,)], "unused artifact retained")
    c.stop(w)
    print("Transactional fault, locked writer, forced kill and revision retention checks passed", flush=True)


if __name__ == "__main__":
    with Cluster() as cluster:
        startup(cluster)
        conditional_deployments(cluster)
        deployments(cluster)
        jobs(cluster)
        faults(cluster)
