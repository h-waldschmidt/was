"""Run disposable TLS integration tests on two machines without sharing private keys."""
import argparse
import ipaddress
import json
import os
from pathlib import Path
import select
import shlex
import signal
import subprocess
import sys
import time

from harness import check, stop


def line(stream, limit):
    if not select.select([stream], [], [], 30)[0]:
        raise TimeoutError("peer did not start in 30 seconds")
    data = stream.readline(limit)
    check(data.endswith(b"\n"), "missing peer configuration")
    return data


def finish_service(server):
    # EOF lets the wrapper stop its listeners and remove the private state.
    try:
        server.stdin.close()
    except BrokenPipeError:
        pass
    try:
        return server.wait(timeout=25)
    except subprocess.TimeoutExpired:
        # A stuck wrapper must not leave the worker or webhook behind.
        try:
            os.killpg(server.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        server.wait()
        raise


def exercise(args, registration):
    worker_ip = args.remote_ip if registration else ""
    command = "cd " + shlex.quote(args.remote_dir) + " && " + shlex.join(
        ["python3", "tests/tls_peer.py", worker_ip])
    ssh = ["ssh", "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", "--", args.remote, command]
    service = [sys.executable, "tests/remote-tls.py", args.local_ip, worker_ip]
    # The peer sends only a public client certificate. The service responds
    # with a temporary endpoint, server certificate and single-test credentials.
    with subprocess.Popen(ssh, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as peer:
        try:
            with subprocess.Popen(service, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                  start_new_session=True) as server:
                try:
                    peer_cert = line(peer.stdout, 8192)
                    server.stdin.write(peer_cert)
                    server.stdin.flush()
                    config = json.loads(line(server.stdout, 65536))
                    config["cli"] = str(Path(args.remote_dir) / "target" / "was")
                    # Let both clocks cross the certificate notBefore boundary
                    # without weakening verification on either peer.
                    time.sleep(2)
                    peer.stdin.write(json.dumps(config).encode() + b"\n")
                    peer.stdin.close()
                    code = peer.wait(timeout=90)
                finally:
                    status = finish_service(server)
                check(status == 0 and code == 0, "cross-host exchange failed")
        finally:
            stop(peer)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("remote", help="SSH destination with a verified host key")
    parser.add_argument("remote_dir", help="absolute path of a built WAS checkout on the peer")
    parser.add_argument("local_ip", type=lambda s: str(ipaddress.IPv4Address(s)))
    parser.add_argument("remote_ip", type=lambda s: str(ipaddress.IPv4Address(s)))
    args = parser.parse_args()
    if not Path(args.remote_dir).is_absolute():
        parser.error("remote_dir must be absolute")
    for registration in (False, True):
        exercise(args, registration)
