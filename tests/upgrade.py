"""Rehearse a standalone binary upgrade and rollback on disposable storage."""
import argparse
from functools import partial
from pathlib import Path
import subprocess

from harness import Cluster, check, cli, wait_for
from recovery import INC, SQUARE, private


def rehearse(c, previous):
    state = private(c.path / "original")
    snapshot = (c.path / "before.sqlite3").resolve()
    guest = (c.path / "seed.wasm").resolve()
    guest.write_bytes(Path(INC).read_bytes())
    config = dict(storage=dict(directory=str(state)), functions=[
        {"name": "calc", "module": str(guest), "class": "best_effort"}])
    old_node = previous / "release" / "was-node"
    check(old_node.is_file() and (previous / "was").is_file(),
          "set PREVIOUS_TARGET to the trusted build directory containing was and release/was-node")
    old = partial(cli, binary=previous / "was")
    worker = c.start("upgrade", config, binaries=previous)
    original = old(worker, "describe", "calc")["revision"]
    active = old(worker, "deploy", "calc", SQUARE)["revision"]
    check(active != original, "deployment did not replace the seed")
    job = old(worker, "async", "calc", 6)["job_id"]
    wait_for(lambda: old(worker, "job", job).get("output") == 36)
    c.stop(worker)
    subprocess.run([old_node, "backup", state, snapshot], check=True, timeout=15)
    guest.unlink()  # A restart must read stored bytes, never re-seed from disk.

    def verify(client, worker):
        check(client(worker, "describe", "calc")["revision"] == active, "lost active revision")
        check(client(worker, "invoke", "calc", 6)["output"] == 36, "wrong upgraded code")
        result = client(worker, "job", job)
        check(result["revision"] == active and result["output"] == 36, result)

    worker = c.start("upgrade", config)
    verify(cli, worker)
    cli(worker, "rollback", "calc", original)
    check(cli(worker, "invoke", "calc", 6)["output"] == 7, "lost original revision")
    cli(worker, "-max-queue-us", 10000000, "deploy", "calc", INC)
    c.stop(worker)

    # Restore a compatible snapshot into a separate directory. Never point
    # an older binary at storage modified by the candidate.
    restored = private(c.path / "restored")
    subprocess.run([old_node, "restore", snapshot, restored], check=True, timeout=15)
    config["storage"]["directory"] = str(restored)
    worker = c.start("upgrade", config, binaries=previous)
    verify(old, worker)
    c.stop(worker)
    print("Standalone upgrade, revision rollback and previous-build restore passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("previous", type=Path, help="trusted build directory with was and release/was-node")
    args = parser.parse_args()
    with Cluster() as cluster:
        rehearse(cluster, args.previous.resolve())
