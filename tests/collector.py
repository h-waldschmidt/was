"""Send one correlated trace and warning through a real Collector, Tempo and Loki."""
import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import urllib.error
import urllib.parse
import urllib.request

from harness import Cluster, check, cli, stop, wait_for
from otlp import counters


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=60).strip()


def start(cluster, image, ports, *args, mounts=()):
    flags = [flag for port in ports for flag in ("-p", f"127.0.0.1::{port}")]
    cid = docker("run", "-d", "--pull=never", *flags, *mounts, image, *args)
    cluster.callback(docker, "rm", "-f", cid)
    return ["http://" + docker("port", cid, str(port)) for port in ports]


def fetch(url, tenant=None):
    req = urllib.request.Request(url)
    if tenant:
        req.add_header("X-Scope-OrgID", tenant)
    try:
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(req, timeout=2) as res:
            return res.status, res.read()
    except urllib.error.HTTPError as error:
        return error.code, error.read()
    except (OSError, urllib.error.URLError):
        return 0, b""


def available(port):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=1):
            return True
    except OSError:
        return False


def exercise(cluster, binary):
    tempo_file = cluster.path.resolve() / "tempo.yaml"
    tempo_file.write_text("""
multitenancy_enabled: true
server:
  http_listen_port: 3200
distributor:
  receivers:
    otlp:
      protocols:
        http:
          endpoint: 0.0.0.0:4318
storage:
  trace:
    backend: local
    local:
      path: /tmp/blocks
    wal:
      path: /tmp/wal
""")
    tempo_file.chmod(0o644)
    tempo, ingest = start(cluster, "grafana/tempo:2.9.0", (3200, 4318), "-config.file=/tempo.yaml",
                          mounts=("-v", f"{tempo_file}:/tempo.yaml:ro"))
    loki, = start(cluster, "grafana/loki:3.5.5", (3100,), "-config.file=/etc/loki/local-config.yaml",
                  "-auth.enabled=true")
    for addr in (tempo, loki):
        wait_for(lambda: fetch(addr + "/ready")[0] == 200, 80, 0.5)

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    receiver = "127.0.0.1:" + str(port)
    config = cluster.path / "collector.json"
    config.write_text(json.dumps({
        "receivers": {"otlp": {"protocols": {"http": {"endpoint": receiver}}}},
        "exporters": {"otlp_http/" + key: {"endpoint": endpoint, "headers": {"X-Scope-OrgID": "north"}}
                      for key, endpoint in (("loki", loki + "/otlp"), ("tempo", ingest))},
        "service": {"telemetry": {"metrics": {"level": "none"}}, "pipelines": {
            "logs": {"receivers": ["otlp"], "exporters": ["otlp_http/loki"]},
            "traces": {"receivers": ["otlp"], "exporters": ["otlp_http/tempo"]}}},
    }))
    stream = cluster.enter_context((cluster.path / "receiver.log").open("w"))
    proc = subprocess.Popen([binary, "--config", config], stdout=stream, stderr=stream)
    cluster.callback(stop, proc)
    wait_for(lambda: available(port) or proc.poll() is not None, 15)
    check(proc.poll() is None, (cluster.path / "receiver.log").read_text()[-900:])
    guest = json.loads(Path("tests/fixtures/structured.json").read_text())
    guest["functions"][0].update(env={"KEY": "secret-value"}, capabilities=["env"])
    env = dict(os.environ, WAS_OTLP_ADDR=receiver, WAS_OTLP_TENANT="north")
    worker = cluster.start("backend", guest, env)
    batch = Path("control/cmd/was/templates/telemetry/input.json").read_text().strip()
    call = cli(worker, "-trace", "call", "summary", batch)
    wait_for(lambda: counters(worker, "logs")["sent_total"] == counters(worker)["sent_total"] == 1)
    trace = tempo + "/api/traces/" + call["trace_id"]
    logs = loki + "/loki/api/v1/query_range?" + urllib.parse.urlencode({"query": '{service_name="was-node"}'})
    for url in (trace, logs):
        check(fetch(url)[0] == 401, "backend accepted a missing tenant")
    wait_for(lambda: fetch(trace, "north")[0] == 200, 40, 0.5)
    wait_for(lambda: b"[redacted]" in fetch(logs, "north")[1], 40, 0.5)
    span, warnings = fetch(trace, "north")[1], fetch(logs, "north")[1]
    check(b"summary" in span and b"parentSpanId" in span, "missing trace linkage")
    check(call["trace_id"].encode() in warnings, "lost log correlation")
    for secret in (b"secret-value", b"reading outside limits", b"readings"):
        check(secret not in span and secret not in warnings, "telemetry contained guest data")
    check(fetch(trace, "south")[0] == 404, "cross-tenant trace")
    status, empty = fetch(logs, "south")
    check(status == 200 and not json.loads(empty)["data"]["result"], "cross-tenant log")
    print("Collector ingestion, Tempo trace, Loki redaction and tenant separation passed")


if __name__ == "__main__":
    for key in list(os.environ):
        if key.startswith(("WAS_", "SPIFFE_")):
            del os.environ[key]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("collector", type=Path)
    args = parser.parse_args()
    with Cluster() as cluster:
        exercise(cluster, args.collector.resolve())
