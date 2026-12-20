"""Rehearse short-lived workload identities inside a private Docker bridge."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile

from harness import check, wait_for


def docker(*args, data=None, timeout=30):
    return subprocess.check_output(["docker", *args], input=data, text=True, timeout=timeout).strip()


def put(container, name, data):
    docker("exec", "-i", container, "sh", "-ec", 'umask 077; cat > "$1"', "sh", "/tmp/" + name, data=data)


def launch(container, name, *command):
    docker("exec", "-d", container, "sh", "-ec",
           'echo $$ > /tmp/$0.pid; exec "$@" > /tmp/$0.log 2>&1', name, *command)


def exists(container, name):
    return docker("exec", container, "sh", "-c",
                  'test -e "/tmp/$1" && echo yes || echo no', "sh", name) == "yes"


def run(tools, image, tmp, stack):
    probe = tmp / "probe"
    env = {k: v for k, v in os.environ.items() if not k.startswith(("WAS_", "SPIFFE_"))}
    subprocess.run(["go", "test", "-c", "-o", probe, "./internal/identity"], cwd="control",
                   check=True, env=dict(env, CGO_ENABLED="0"), timeout=180)
    group = "spire-" + secrets.token_hex(5)
    docker("network", "create", "--internal", group)
    stack.callback(docker, "network", "rm", group)
    hosts = []
    for side in ("server", "caller"):
        cid = docker("run", "-d", "--network", group, "--shm-size=256m", "--name", group + "-" + side,
                     "--pull=never", image)
        hosts.append(cid)
        stack.callback(docker, "rm", "-f", cid)
        docker("cp", str(tools / "spire-agent"), cid + ":/tmp/agent")
    service, caller = hosts
    docker("cp", str(tools / "spire-server"), service + ":/tmp/authority")
    docker("cp", str(probe), caller + ":/tmp/probe")
    ip = docker("inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", service)
    put(service, "server.conf", '''
server {
    bind_address = "0.0.0.0"
    bind_port = "8081"
    trust_domain = "example.org"
    data_dir = "/tmp/server"
}
plugins {
    DataStore "sql" {
        plugin_data {
            database_type = "sqlite3"
            connection_string = "/tmp/data.db"
        }
    }
    KeyManager "disk" {
        plugin_data { keys_path = "/tmp/keys.json" }
    }
    NodeAttestor "join_token" { plugin_data {} }
}
''')

    def authority():
        launch(service, "authority", "/tmp/authority", "run", "-config", "/tmp/server.conf",
               "-socketPath", "/tmp/server.sock")
        wait_for(lambda: exists(service, "server.sock"), 15)

    def admin(cmd, verb, *flags):
        return docker("exec", service, "/tmp/authority", cmd, verb, "-socketPath", "/tmp/server.sock", *flags)

    def logs(host, name):
        return docker("exec", host, "sh", "-c", 'cat "/tmp/$1.log" 2>/dev/null || true', "sh", name)

    def serve_agent(host, name, identities):
        parent = "spiffe://example.org/test/" + name
        put(host, "token", admin("token", "generate", "-spiffeID", parent).split()[-1])
        put(host, "bundle.pem", admin("bundle", "show") + "\n")
        for role, binary in identities.items():
            admin("entry", "create", "-parentID", parent, "-spiffeID", "spiffe://example.org/a/" + role,
                  "-selector", "unix:path:" + binary, "-x509SVIDTTL", "20")
        put(host, "agent.conf", f'''
agent {{
    data_dir = "/tmp/identity"
    trust_domain = "example.org"
    server_address = "{ip}"
    server_port = 8081
    trust_bundle_path = "/tmp/bundle.pem"
}}
plugins {{
    KeyManager "memory" {{ plugin_data {{}} }}
    NodeAttestor "join_token" {{ plugin_data {{}} }}
    WorkloadAttestor "unix" {{
        plugin_data {{
            discover_workload_path = true
            workload_size_limit = -1
        }}
    }}
}}
''')
        launch(host, "identity", "/tmp/agent", "run", "-config", "/tmp/agent.conf",
               "-socketPath", "/tmp/workload.sock", "-joinTokenFile", "/tmp/token")
        wait_for(lambda: exists(host, "workload.sock"), 20, 0.4)

    try:
        authority()
        serve_agent(service, "backend", dict(proxy="/app/target/was-scheduler", worker="/app/target/release/was-node"))
        serve_agent(caller, "frontend", dict(caller="/tmp/probe"))
        address = f"{ip}:8443"
        proxy = json.loads(Path("examples/spiffe-proxy.json").read_text())
        proxy.update(listen=address, heartbeat_ttl_ms=3000)
        proxy["spiffe"] = dict(id="spiffe://example.org/a/proxy",
                               grants=[dict(client="spiffe://example.org/a/caller", invoke=["inc"])])
        backend = json.loads(Path("examples/spiffe-worker.json").read_text())
        backend.update(heartbeat_ms=500)
        backend["spiffe_registration"]["proxy"] = address
        put(service, "proxy.json", json.dumps(proxy))
        put(service, "worker.json", json.dumps(backend))
        endpoint = "SPIFFE_ENDPOINT_SOCKET=unix:///tmp/workload.sock"
        launch(service, "proxy", "env", endpoint, "target/was-scheduler", "/tmp/proxy.json")
        launch(service, "worker", "env", endpoint, "target/release/was-node", "/tmp/worker.json")
        launch(caller, "traffic", "env", endpoint, "WAS_TEST_SPIRE=" + address, "WAS_TEST_PHASES=/tmp",
               "/tmp/probe", "-test.v", "-test.run=^TestLiveRotation$")
        wait_for(lambda: exists(caller, "rotated"), 45, 0.5)
        docker("exec", service, "sh", "-ec", 'kill -TERM "$(cat /tmp/authority.pid)"')
        wait_for(lambda: exists(caller, "expired"), 45, 0.5)
        authority()
        wait_for(lambda: logs(caller, "traffic").endswith("\nPASS"), 55, 0.5)
        print(logs(caller, "traffic"))
    except Exception:
        for host, name in ((service, "proxy"), (service, "worker"), (service, "authority"),
                           (service, "identity"), (caller, "identity"), (caller, "traffic")):
            for line in logs(host, name).splitlines()[-4:]:
                if "token" not in line.lower():
                    print(name, line[:240])
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bin", type=Path, help="directory with the Linux spire-server and spire-agent binaries")
    parser.add_argument("image", help="local WAS integration image")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        run(args.bin.resolve(), args.image, Path(tmp), stack)
