"""Remote half of remote-tls.py. Runs inside the client container."""
import base64
from contextlib import contextmanager
import json
import os
from pathlib import Path
import ssl
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request


def invocation(cfg, env):
    url = cfg["url"]
    curl = ["curl", "--silent", "--noproxy", "*", "--max-time", "5",
            "--cacert", "server.crt", "--tlsv1.3"]
    client = ["--cert", "client.crt", "--key", "client.key"]
    health = url + "/health"
    subprocess.run(curl + client + ["--fail", "-o", "/dev/null", health], check=True)
    if subprocess.run(curl + ["-o", "/dev/null", health]).returncode == 0:
        raise RuntimeError("worker accepted a client without a certificate")
    def check_status(args, expected):
        status = subprocess.check_output(curl + client + ["-o", "/dev/null",
            "-w", "%{http_code}"] + args, text=True)
        if status != expected:
            raise RuntimeError(f"expected {expected}, got {status}")
    publish = cfg["webhook_url"] + "/publish"
    if subprocess.run(curl + ["-d", "41", "-o", "/dev/null", publish]).returncode == 0:
        raise RuntimeError("webhook accepted a client without a certificate")
    check_status(["-d", "41", publish], "401")
    check_status(["-d", "41", "-H", "Authorization: Bearer " + cfg["token"], publish], "401")
    publisher = ["-H", "Authorization: Bearer " + cfg["webhook_token"]]
    operator = ["-H", "Authorization: Bearer " + cfg["webhook_admin"]]
    event = ["-d", "41", "-H", "X-Message-ID: tls-test", publish]
    check_status(operator + event, "401")
    check_status(publisher + event, "202")
    check_status(publisher + event, "200")
    for path in ("/queue", "/dlq"):
        check_status(publisher + [cfg["webhook_url"] + path], "401")
        check_status(operator + [cfg["webhook_url"] + path], "200")
    check_status([url + "/metrics"], "401")
    check_status(["-X", "POST", "-H", "Authorization: Bearer " + cfg["token"],
                  url + "/functions"], "401")
    result = subprocess.check_output([os.path.expanduser(cfg["cli"]), "-node",
        url, "invoke", "inc", "41"], env=env, text=True, timeout=10)
    event = json.loads(result)
    if event["node"] != cfg["node"] or event["output"] != 42:
        raise RuntimeError("wrong invocation result")
    cli = [cfg["cli"], "-node", url]
    queued = json.loads(subprocess.check_output(cli + ["async", "inc", "41"], env=env, timeout=10))
    job_id = queued["job_id"]
    check_status([url + "/jobs/" + job_id], "401")
    check_status(["-H", "Authorization: Bearer " + cfg["token"],
                  url + "/jobs/" + job_id + "?wait_ms=1001"], "400")

    def completed():
        job = json.loads(subprocess.check_output(cli + ["-wait-ms", "100", "job", job_id], env=env, timeout=5))
        return job["job_id"] == job_id and job.get("output") == 42

    wait_for(completed, "authenticated job result")
    module = str(Path(cfg["cli"]).with_name("increment.wasm"))
    privileged = dict(env, WAS_ADMIN_TOKEN=cfg["admin"])
    for args, status in [(["-create-only", "deploy", "extra", module], "deployed"),
                         (["delete", "extra"], "deleted")]:
        result = subprocess.check_output(cli + args, env=privileged, text=True, timeout=10)
        if json.loads(result)["status"] != status:
            raise RuntimeError(f"unexpected admin response {result}")
    data = ["-H", "Authorization: Bearer " + cfg["token"]]
    check_status(data + [url + "/functions/extra/revisions"], "401")
    history = json.loads(subprocess.check_output(cli + ["revisions", "extra"], env=privileged, timeout=10))
    if len(history) != 1 or history[0]["active"]:
        raise RuntimeError("wrong history after delete")
    revision = history[0]["revision"]
    check_status(data + ["-X", "POST", url + "/functions/extra/rollback/" + revision], "401")
    subprocess.check_output(cli + ["rollback", "extra", revision], env=privileged, timeout=10)
    guarded = cli + ["-if-revision", revision, "-require-same-interface", "deploy", "extra", module]
    subprocess.check_output(guarded, env=privileged, timeout=10)
    stale = subprocess.run(guarded, env=privileged, capture_output=True, timeout=10)
    if not stale.returncode or not stale.stderr.startswith(b"412 "):
        raise RuntimeError("stale revision accepted over mTLS")
    if json.loads(subprocess.check_output(cli + ["invoke", "extra", "8"], env=env, timeout=10))["output"] != 9:
        raise RuntimeError("rollback did not restore deleted function")
    print("remote revision history and rollback admin checks passed", file=sys.stderr)
    check_status(data + ["-X", "POST", url + "/functions/extra/replace/" + revision], "401")
    release = [cfg["cli"], "-nodes", url, "-expect", "64"]
    probe = ["rollout", "extra", str(Path(module).with_name("square.wasm")), "8"]
    preview = json.loads(subprocess.check_output(release + probe, env=privileged, timeout=10))
    result = json.loads(subprocess.check_output(release + ["-apply-plan", preview["plan_id"]] + probe,
                                                env=privileged, timeout=10))
    if result["status"] != "complete" or result["workers"][0]["status"] != "verified":
        raise RuntimeError("rollout did not verify the new revision")
    print("remote rollout, role separation and checked probe passed", file=sys.stderr)
    component = str(Path(cfg["cli"]).with_name("sensor-summary.wasm"))
    deployed = json.loads(subprocess.check_output(cli + ["deploy", "summary", component], env=privileged, timeout=10))
    pinned = ["-build", deployed["sha256"], "-contract", deployed["contract_sha256"]]
    response = subprocess.check_output(cli + pinned + ["raw", "summary"], env=env,
        input=bytes.fromhex("93 11 94 0f 15 18 1f 92 12 1c"), timeout=10)
    if response != bytes.fromhex("81 a2 6f 6b 93 11 02 5b"):
        raise RuntimeError("incorrect WIT result over TLS")
    print("remote WIT deployment and MessagePack invocation passed", file=sys.stderr)
    print("remote mTLS, data and admin roles, webhook delivery, invocation and deployment passed", file=sys.stderr)


def wait_for(check, description):
    deadline = time.monotonic() + 6
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(0.1)
    raise TimeoutError(description)


def registration(cfg, env, ip):
    ctx = ssl.create_default_context(cafile="server.crt")
    ctx.load_cert_chain("client.crt", "client.key")
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}),
                                         urllib.request.HTTPSHandler(context=ctx))

    def request(path, body=None, expected=200):
        token = cfg["admin" if body else "token"]
        req = urllib.request.Request(cfg["url"] + path,
            data=json.dumps(body).encode() if body else None,
            headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
        try:
            response = opener.open(req, timeout=3)
        except urllib.error.HTTPError as error:
            response = error
        with response:
            if response.status != expected:
                raise RuntimeError(f"{path} expected {expected}, got {response.status}")
            return json.load(response) if expected == 200 else None

    if request("/nodes"):
        raise RuntimeError("expected an empty scheduler")
    executable = Path(cfg["cli"]).expanduser().parent / "release" / "was-node"
    Path("worker.json").write_text(json.dumps({
        "node": cfg["node"], "listen": ip + ":0", "functions": [
            {"name": "inc", "class": "best_effort",
             "module": str(executable.parent.parent / "increment.wasm")}],
        "tls_cert": "client.crt", "tls_key": "client.key", "tls_client_ca": "server.crt",
        "scheduler": cfg["url"], "heartbeat_ms": 500, "capacity": 3,
    }))

    @contextmanager
    def worker(**overrides):
        settings = dict(env, WAS_SCHEDULER_TOKEN=cfg["admin"])
        settings.update(overrides)
        with open("worker.log", "w") as log, subprocess.Popen(
            [executable, "worker.json"], env=settings, stderr=log
        ) as process:
            try:
                yield
            finally:
                process.terminate()
                try:
                    process.wait(4)
                except subprocess.TimeoutExpired:
                    process.kill()

    try:
        for overrides, reason in [({"WAS_SCHEDULER_TOKEN": ""}, "was_scheduler_token"),
                                  ({"WAS_TLS_CA": "client.crt"}, "certificate"),
                                  ({"WAS_SCHEDULER_TOKEN": cfg["token"]}, "401")]:
            with worker(**overrides):
                wait_for(lambda: reason in Path("worker.log").read_text().lower(), reason)
                if request("/nodes"):
                    raise RuntimeError("scheduler accepted an invalid registration")
        with worker():
            node, = wait_for(lambda: request("/nodes"), "registration")
            address = node["address"]
            if not address.startswith("https://" + ip + ":") or not int(address.rsplit(":", 1)[1]):
                raise RuntimeError("incorrect advertised endpoint")
            if node["capacity"] != 3 or not node["dynamic"] or node.get("functions") != ["inc"]:
                raise RuntimeError("incorrect registration metadata")
            request("/place/absent", expected=404)
            build = node["builds"]["inc"]
            selected = request("/place/inc/build/" + build["sha256"] + "." + build["contract_sha256"])
            if selected["address"] != address:
                raise RuntimeError("incorrect build placement")
            request("/place/inc/build/" + "0" * 64, expected=404)
            request("/nodes/drain", {"address": address})
            time.sleep(2.5)  # Several heartbeats and more than one scheduler TTL.
            request("/place/inc", expected=503)
            request("/nodes/drain", {"address": address, "drain": False})
            placement = request("/place/inc")
            if placement["address"] != address or not 0 < placement["lease_ms"] <= 2000:
                raise RuntimeError("wrong placement after resuming worker")
        wait_for(lambda: request("/nodes")[0]["stale"], "expiry")
        request("/place/inc", expected=503)
    except Exception:
        print(Path("worker.log").read_text(), file=sys.stderr)
        raise
    print("remote mTLS registration, CA and role rejection, renewal, drain and expiry passed", file=sys.stderr)


def burst_run(cfg, env):
    from mixed import phase

    # Only this disposable peer process and its children use these keys.
    # Keep the certificate paths valid when switching to the fixture root.
    for key in ("WAS_TLS_CA", "WAS_TLS_KEY", "WAS_TLS_CERT"):
        env[key] = str(Path(env[key]).resolve())
    os.environ.update(env, WAS_ADMIN_TOKEN=cfg["admin"])
    os.chdir(Path(cfg["cli"]).resolve().parents[1])
    samples, rate, budget_us = cfg["burst"]
    report = phase(cfg["url"], cfg["url"], "mtls", "continuous", samples, rate, 0, False, budget_us)
    # stdout is the private certificate exchange with the other container.
    with open("/tmp/was-burst.jsonl", "x") as stream:
        print(json.dumps(report), file=stream)


def main():
    ip = sys.argv[1] if len(sys.argv) > 1 else None
    with tempfile.TemporaryDirectory() as tmp:
        os.chdir(tmp)
        extensions = ["-addext", "extendedKeyUsage=clientAuth"]
        if ip:
            extensions = ["-addext", "extendedKeyUsage=clientAuth,serverAuth",
                          "-addext", "subjectAltName=IP:" + ip]
        subprocess.run(["openssl", "req", "-x509", "-newkey", "ec",
            "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-days", "1",
            "-subj", "/CN=was-test-client", "-addext", "basicConstraints=critical,CA:FALSE",
            *extensions, "-keyout", "client.key", "-out", "client.crt"], check=True)
        print(base64.b64encode(Path("client.crt").read_bytes()).decode(), flush=True)
        cfg = json.loads(input())
        Path("server.crt").write_text(cfg["cert"])
        env = {k: v for k, v in os.environ.items() if not k.startswith("WAS_")}
        env.update(WAS_TLS_CA="server.crt", WAS_TLS_KEY="client.key",
                   WAS_TLS_CERT="client.crt", WAS_AUTH_TOKEN=cfg["token"])
        if ip:
            registration(cfg, env, ip)
        elif "burst" in cfg:
            burst_run(cfg, env)
        else:
            invocation(cfg, env)


if __name__ == "__main__":
    main()
