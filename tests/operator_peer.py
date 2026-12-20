"""Rehearse operator changes and audit export on two built WAS checkouts."""
import argparse
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
import time

from harness import Cluster, check, stop, wait_for


def client(config):
    with tempfile.TemporaryDirectory() as tmp:
        ca = Path(tmp) / "ca.pem"
        ca.write_text(config["certificate"])
        env = {k: v for k, v in os.environ.items() if not k.startswith("WAS_")}
        env["WAS_TLS_CA"] = str(ca)
        cmd = ["target/was", "-operator", "-node", config["url"], "-worker", config["worker"]]

        def run(role, *args):
            return subprocess.run(cmd + list(args), capture_output=True, timeout=15,
                                  env=dict(env, WAS_OPERATOR_TOKEN=config[role]))

        created = run("deploy", "-create-only", "deploy", "extra", "target/increment.wasm")
        check(created.returncode == 0 and json.loads(created.stdout)["status"] == "deployed", created.stderr)
        denied = run("deploy", "delete", "extra")
        check(denied.returncode != 0 and b"403" in denied.stderr, "missing scope did not return 403")
        deleted = run("delete", "delete", "extra")
        check(deleted.returncode == 0 and json.loads(deleted.stdout)["status"] == "deleted", deleted.stderr)


def archive(page):
    # The expected digest stays on the source host. Only the test page travels.
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "changes.jsonl"
        with path.open("xb") as f:
            f.write(page)
            f.flush()
            os.fsync(f.fileno())
        print(hashlib.sha256(path.read_bytes()).hexdigest())
        with path.open("ab") as f:
            f.write(b"altered\n")
        print(hashlib.sha256(path.read_bytes()).hexdigest())


def exercise(args, cluster):
    def peer(mode, data):
        remote = "cd " + shlex.quote(args.remote_dir) + " && python3 tests/operator_peer.py " + mode
        return subprocess.check_output(["ssh", "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8",
                                        "--", args.remote, remote], input=data, timeout=60)

    path = cluster.path.resolve()
    cert, key = path / "server.pem", path / "server.key"
    subprocess.run(["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
                    "-nodes", "-days", "1", "-subj", "/CN=operator", "-addext",
                    "subjectAltName=IP:" + args.local_ip, "-addext", "extendedKeyUsage=serverAuth",
                    "-out", cert, "-keyout", key], check=True)
    env = {k: v for k, v in os.environ.items() if not k.startswith("WAS_")}
    secrets = json.loads(subprocess.check_output(["go", "run", "../tests/fixtures/operator_tokens.go"],
                                                cwd="control", env=env, timeout=90))
    keys, journal = path / "keys.json", path / "audit.db"
    keys.write_text(json.dumps(secrets.pop("jwks")))
    address = cluster.start("operator", json.loads(Path("examples/b.json").read_text()), env)
    worker = address[6:]
    settings = dict(tenant="east", issuer="https://login.example.org/team", client_id="console",
                    jwks_file=str(keys), audit_db=str(journal),
                    grants=[dict(subject="user-41", worker=worker, deploy=["extra"], delete=["extra"])])
    config = dict(operator=settings, nodes=[dict(address=address, capacity=1)],
                  listen=args.local_ip + ":0", tls_key=str(key), tls_cert=str(cert))
    file, log = path / "operator.json", path / "operator.log"
    file.write_text(json.dumps(config))
    with log.open("w") as stream, subprocess.Popen(["target/was-scheduler", file], stderr=stream, env=env) as server:
        def ready():
            lines = log.read_text().splitlines()
            check(server.poll() is None, lines)
            return next((line.split()[-1] for line in lines if "listening with TLS" in line), None)

        try:
            url = "https://" + wait_for(ready)
            time.sleep(2)  # Allow the peer clock to pass the certificate start time.
            secrets.update(url=url, worker=worker, certificate=cert.read_text())
            peer("--client", json.dumps(secrets).encode())
        finally:
            stop(server)

    output = path / "changes.jsonl"
    subprocess.check_output(["target/was-scheduler", "audit-export", "--stream", "changes", journal, output])
    page = output.read_bytes()
    rows = [json.loads(line) for line in page.splitlines()]
    check([r["outcome"] for r in rows] == ["applied", "denied", "applied"], "incorrect audit outcomes")
    check(all(r["caller"] == "oidc:https://login.example.org/team#user-41" for r in rows), "wrong audit actor")
    check(all(secrets[k].encode() not in page for k in ("deploy", "delete")), "token leaked to audit")
    original, modified = peer("--archive", page).decode().splitlines()
    digest = hashlib.sha256(page).hexdigest()
    check(original == digest and modified != digest, "off-host archive verification failed")
    print("Operator changes, scope denial and off-host audit integrity checks passed")


if __name__ == "__main__":
    if sys.argv[1:] == ["--client"]:
        client(json.load(sys.stdin))
    elif sys.argv[1:] == ["--archive"]:
        archive(sys.stdin.buffer.read())
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("remote")
        parser.add_argument("remote_dir")
        parser.add_argument("local_ip", type=lambda s: str(ipaddress.IPv4Address(s)))
        args = parser.parse_args()
        if not Path(args.remote_dir).is_absolute():
            parser.error("expected an absolute path on the remote host")
        with Cluster() as cluster:
            exercise(args, cluster)
