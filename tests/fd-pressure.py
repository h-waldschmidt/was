#!/usr/bin/env python3
"""Portable optional integration test for worker FD-limit resilience.

Verifies that:
1. Under RLIMIT_NOFILE=128 with 128 concurrent idle TCP connections, was-node
   stays alive (connection cap + EMFILE recovery) and serves fresh shm:// health
   checks both during and after network pressure.
2. Under RLIMIT_NOFILE=48, was-node emits an explicit startup diagnostic warning.

Usage:
  python3 tests/fd-pressure.py [--bind-ip IP] [--nofile 128] [--conns 128]
"""

import argparse
import json
import resource
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def detect_non_loopback_ip() -> str:
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("192.0.2.1", 80))
        ip = s.getsockname()[0]
        if ip and not ip.startswith("127."):
            return ip
    except OSError:
        pass
    finally:
        s.close()
    raise RuntimeError("could not auto-detect non-loopback IPv4; pass --bind-ip")


def hold_local_connections(host: str, port: int, count: int) -> list[socket.socket]:
    sockets = []
    for _ in range(count):
        try:
            sockets.append(socket.create_connection((host, port), timeout=1.5))
        except OSError:
            break
    return sockets


def run_pressure(bind_ip: str, nofile: int, conns: int) -> dict:
    with tempfile.TemporaryDirectory(dir="target") as tmp:
        path = Path(tmp)
        name = "fdp-" + secrets.token_hex(4)
        cfg = path / "cfg.json"
        listen_addr = f"[{bind_ip}]:0" if ":" in bind_ip else f"{bind_ip}:0"
        cfg.write_text(json.dumps({
            "node": name,
            "listen": listen_addr,
            "functions": [],
            "allow_anonymous": True,
        }))
        log = path / "worker.log"

        def limit_worker() -> None:
            resource.setrlimit(resource.RLIMIT_NOFILE, (nofile, nofile))

        with log.open("w") as stderr, subprocess.Popen(
            ["target/release/was-node", str(cfg)],
            stderr=stderr,
            preexec_fn=limit_worker,
        ) as worker:
            try:
                addr = None
                for _ in range(80):
                    text = log.read_text()
                    if "remote listener on " in text:
                        addr = text.split("remote listener on ")[1].splitlines()[0].strip()
                        break
                    if worker.poll() is not None:
                        raise RuntimeError(f"worker exited early ({worker.returncode}):\n{text}")
                    time.sleep(0.05)
                if not addr:
                    raise RuntimeError(f"timed out waiting for listener:\n{log.read_text()}")

                host, port_s = addr.rsplit(":", 1)
                host = host.strip("[]")
                port = int(port_s)
                cli = ["target/was", "-node", f"shm://{name}", "health"]
                subprocess.run(cli, check=True, stdout=subprocess.DEVNULL, timeout=4)

                held = hold_local_connections(host, port, conns)
                opened = len(held)
                try:
                    assert opened >= nofile // 2, f"insufficient pressure: opened {opened}"
                    time.sleep(0.25)
                    assert worker.poll() is None, "worker crashed under FD pressure"
                    subprocess.run(cli, check=True, stdout=subprocess.DEVNULL, timeout=4)
                finally:
                    for s in held:
                        s.close()
                time.sleep(0.3)
                assert worker.poll() is None, "worker exited after FD pressure"
                subprocess.run(cli, check=True, stdout=subprocess.DEVNULL, timeout=4)
                return {
                    "nofile": nofile,
                    "requested_conns": conns,
                    "opened_conns": opened,
                    "shm_health_during_pressure": True,
                    "shm_health_after_recovery": True,
                }
            finally:
                worker.terminate()
                try:
                    worker.wait(timeout=6)
                except subprocess.TimeoutExpired:
                    worker.kill()
                    worker.wait()


def check_low_nofile_warning() -> bool:
    with tempfile.TemporaryDirectory(dir="target") as tmp:
        path = Path(tmp)
        name = "fdlow-" + secrets.token_hex(4)
        cfg = path / "cfg.json"
        cfg.write_text(json.dumps({"node": name, "functions": []}))
        log = path / "low.log"

        def limit_48() -> None:
            resource.setrlimit(resource.RLIMIT_NOFILE, (48, 48))

        with log.open("w") as stderr, subprocess.Popen(
            ["target/release/was-node", str(cfg)],
            stderr=stderr,
            preexec_fn=limit_48,
        ) as worker:
            try:
                for _ in range(30):
                    if "RLIMIT_NOFILE" in log.read_text() or worker.poll() is not None:
                        break
                    time.sleep(0.05)
                return "RLIMIT_NOFILE" in log.read_text()
            finally:
                worker.terminate()
                try:
                    worker.wait(timeout=4)
                except subprocess.TimeoutExpired:
                    worker.kill()
                    worker.wait()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bind-ip", default="")
    ap.add_argument("--nofile", type=int, default=128)
    ap.add_argument("--conns", type=int, default=128)
    args = ap.parse_args()

    bind_ip = args.bind_ip or detect_non_loopback_ip()
    res = run_pressure(bind_ip, args.nofile, args.conns)
    res["low_nofile_48_warning"] = check_low_nofile_warning()
    print(json.dumps(res, indent=2))
    if not res["low_nofile_48_warning"]:
        print("missing RLIMIT_NOFILE startup warning under 48 FDs", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
