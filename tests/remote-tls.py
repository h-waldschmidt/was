"""Start an isolated TLS listener and exchange configuration with tls_peer.py."""
import base64
from contextlib import contextmanager, nullcontext
import sys
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import time


@contextmanager
def webhook(ip, node, env, cert, key, ca):
    token = secrets.token_hex(24)
    admin = secrets.token_hex(24)
    inbox = cert.parent / "webhook-queue"
    inbox.mkdir(mode=0o700)
    settings = dict(env, WAS_BROKER_TLS_CERT=str(cert), WAS_BROKER_TLS_KEY=str(key),
                    WAS_BROKER_TLS_CLIENT_CA=str(ca), WAS_BROKER_AUTH_TOKEN=token, WAS_BROKER_ADMIN_TOKEN=admin)
    with subprocess.Popen(["target/was-connector", "-broker", "http", "-listen", ip + ":0",
                           "-queue-dir", str(inbox.resolve()),
                           "-target", "shm://" + node, "-function", "inc", "-abi", "i32"],
                          env=settings, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          text=True) as broker:
        try:
            line = broker.stderr.readline().strip()
            if not line.startswith("http broker listening on "):
                raise RuntimeError(line)
            yield dict(webhook_url="https://" + line.split()[-1], webhook_token=token, webhook_admin=admin)
        finally:
            broker.terminate()
            try:
                output, err = broker.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                broker.kill()
                raise
        if broker.returncode or json.loads(output)["acked"] != 1:
            raise RuntimeError(f"webhook did not deliver the event: {output} {err}")


def main():
    listen_ip, worker_ip, *burst = sys.argv[1:]
    with tempfile.TemporaryDirectory(dir="target") as tmp:
        path = Path(tmp)
        cert, key = path / "server.crt", path / "server.key"
        subprocess.run(["openssl", "req", "-x509", "-newkey", "ec",
            "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-days", "1",
            "-subj", "/CN=was-test-worker", "-addext", f"subjectAltName=IP:{listen_ip}",
            "-addext", "basicConstraints=critical,CA:FALSE", "-addext", "extendedKeyUsage=serverAuth",
            "-keyout", key, "-out", cert], check=True)
        ca = path / "client.crt"
        line = sys.stdin.readline().strip()
        if not line:
            raise RuntimeError("TLS peer closed before sending its certificate")
        ca.write_bytes(base64.b64decode(line, validate=True))
        node = "tls-" + secrets.token_hex(6)
        token = secrets.token_hex(24)
        admin = secrets.token_hex(24)
        config = path / "service.json"
        settings = dict(listen=f"{listen_ip}:0", auth_token=token, admin_token=admin,
                        tls_cert=str(cert), tls_key=str(key), tls_client_ca=str(ca))
        if worker_ip:
            binary = "target/was-scheduler"
            prefix = "listening with TLS 1.3 on "
            settings.update(nodes=[], heartbeat_ttl_ms=2000)
        else:
            binary = "target/release/was-node"
            prefix = "remote listener on "
            state = path / "state"
            state.mkdir(mode=0o700)
            settings["storage"] = dict(directory=str(state.resolve()))
            settings.update(node=node, functions=[{"name": "inc", "class": "best_effort",
                                                   "module": "target/increment.wasm"}])
            if burst:
                from mixed import functions
                settings["functions"] = functions()
        config.write_text(json.dumps(settings))
        log = path / "service.log"
        env = {k: v for k, v in os.environ.items() if not k.startswith("WAS_")}
        with log.open("w") as stderr, subprocess.Popen(
            [binary, config], env=env, stderr=stderr
        ) as service:
            try:
                for _ in range(100):
                    lines = log.read_text().splitlines()
                    if service.poll() is not None:
                        raise RuntimeError(log.read_text())
                    url = next((line.split()[-1] for line in lines
                                if line.startswith(prefix)), None)
                    if url:
                        break
                    time.sleep(0.05)
                else:
                    raise TimeoutError("service failed to start")
                message = dict(cert=cert.read_text(), token=token, node=node,
                               url="https://" + url, cli=str(Path("target/was").resolve()))
                message["admin"] = admin
                if burst:
                    message["burst"] = list(map(int, burst))
                hook = nullcontext({}) if worker_ip or burst else webhook(listen_ip, node, env, cert, key, ca)
                with hook as details:
                    message.update(details)
                    print(json.dumps(message), flush=True)
                    sys.stdin.read()
            finally:
                service.terminate()
                try:
                    service.wait(10)
                except subprocess.TimeoutExpired:
                    service.kill()


if __name__ == "__main__":
    main()
