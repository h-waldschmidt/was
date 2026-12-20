"""Compare one disposable kind deployment with the same local Docker image."""
import argparse
import json
import re
import secrets
import subprocess
import time

from harness import check, stop, wait_for


def command(*args, data=None, timeout=90):
    return subprocess.check_output(args, input=data, text=True, timeout=timeout).strip()


def ready(run):
    try:
        reply = command(*run, "target/was", "-node", "shm://router", "invoke", "inc", "6")
        return json.loads(reply)["output"] == 7
    except subprocess.CalledProcessError:
        return False


def measure(args, mode, start, run, container):
    worker, router = "shm://a", "shm://router"

    def call(endpoint, *params):
        return json.loads(command(*run, "target/was", "-node", endpoint, *params))

    def usage():
        return json.loads(command("docker", "stats", "--no-stream", "--format", "json", container))

    wait_for(lambda: ready(run), 80, 0.4)
    startup = time.monotonic() - start
    idle = usage()
    with subprocess.Popen([*run, "target/was", "-node", router, "-expect", "7",
                           "-n", str(args.samples), "bench", "inc", "6"],
                          text=True, stdout=subprocess.PIPE) as load:
        try:
            time.sleep(0.5)
            loaded = usage()
            check(load.poll() is None, "increase --samples so load spans the resource sample")
            output, _ = load.communicate(timeout=60 + args.samples / 500)
            check(load.returncode == 0, "load failed")
        finally:
            stop(load)
    result = json.loads(output)
    check(result["samples"] == args.samples and result["output_checked"], "unchecked result")
    call(worker, "deploy", "inc", "target/square.wasm")
    check(call(router, "invoke", "inc", "6")["output"] == 36, "rollout")
    call(router, "drain", worker)
    wait_for(lambda: call(router, "nodes")[0]["routing_drained"], 10)
    refused = subprocess.run([*run, "target/was", "-node", router, "invoke", "inc", "6"],
                             capture_output=True, timeout=20)
    check(refused.returncode and b"503" in refused.stderr, "proxy accepted work during drain")
    return dict(mode=mode, start_seconds=round(startup, 3), samples=args.samples,
                round_trip_ns=result["round_trip_ns"], idle_cpu=idle["CPUPerc"], idle_memory=idle["MemUsage"],
                loaded_cpu=loaded["CPUPerc"], loaded_memory=loaded["MemUsage"])


def exercise(args):
    name = "was-study-" + secrets.token_hex(5)
    kubectl = ["kubectl", "--context", "kind-" + args.cluster]
    k = [*kubectl, "-n", name]
    # A single local scheduler and worker share private IPC. No Service,
    # credentials, host mounts or API requests from the invocation path.
    router = json.dumps(dict(listen="shm://router", nodes=[dict(address="shm://a", capacity=1)]))
    command_line = (f"echo '{router}' > /tmp/router.json; target/was-scheduler /tmp/router.json & "
                    "exec target/release/was-node examples/a.json")
    started = time.monotonic()
    command("docker", "run", "--pull=never", "-d", "--name", name, "--network=none", "--cpus=2",
            "--memory=512m", "--shm-size=256m", "--entrypoint=/bin/sh", args.image, "-ec", command_line)
    try:
        run = ["docker", "exec", name]
        row = measure(args, "docker", started, run, name)
        begin = time.monotonic()
        command("docker", "restart", "-t", "10", name)
        wait_for(lambda: ready(run), 30)
        row["replace_seconds"] = round(time.monotonic() - begin, 3)
        print(json.dumps(row), flush=True)
    finally:
        command("docker", "rm", "-f", name)

    node = args.cluster + "-control-plane"
    check(command(*kubectl, "get", "node", node, "-o", "name") == "node/" + node, "unexpected cluster")
    labels = {"app": name}
    container = dict(name="worker", image=args.image, imagePullPolicy="Never",
                     command=["/bin/sh", "-ec", command_line],
                     resources=dict(limits=dict(cpu="2", memory="512Mi"), requests=dict(cpu="100m")),
                     securityContext=dict(allowPrivilegeEscalation=False, capabilities=dict(drop=["ALL"])),
                     volumeMounts=[dict(name="shared", mountPath="/dev/shm")])
    pod = dict(automountServiceAccountToken=False, containers=[container],
               volumes=[dict(name="shared", emptyDir=dict(medium="Memory", sizeLimit="256Mi"))])
    deploy = dict(apiVersion="apps/v1", kind="Deployment", metadata=dict(name="worker"),
                  spec=dict(replicas=1, selector=dict(matchLabels=labels),
                            template=dict(metadata=dict(labels=labels), spec=pod)))
    command(*kubectl, "create", "namespace", name)
    try:
        started = time.monotonic()
        command(*k, "create", "-f", "-", data=json.dumps(deploy))
        command(*k, "rollout", "status", "deployment/worker", "--timeout=80s")
        run = [*k, "exec", "deployment/worker", "--"]
        row = measure(args, "kind", started, run, node)
        # Exercise optimistic coordination independently from WAS leases.
        lease = dict(apiVersion="coordination.k8s.io/v1", kind="Lease", metadata=dict(name="rollout"),
                     spec=dict(holderIdentity="first", leaseDurationSeconds=30))
        initial = json.loads(command(*k, "create", "-f", "-", "-o", "json", data=json.dumps(lease)))
        initial["spec"]["holderIdentity"] = "second"
        command(*k, "replace", "-f", "-", data=json.dumps(initial))
        stale = subprocess.run([*k, "replace", "-f", "-"], text=True, input=json.dumps(initial),
                               capture_output=True, timeout=30)
        check(stale.returncode and "Conflict" in stale.stderr, "stale lease update accepted")
        old = command(*k, "get", "pods", "-o", "name")
        begin = time.monotonic()
        command(*k, "delete", old, "--wait=true", "--timeout=45s")
        command(*k, "rollout", "status", "deployment/worker", "--timeout=80s")
        check(old != command(*k, "get", "pods", "-o", "name"), "worker was not replaced")
        wait_for(lambda: ready(run), 30)
        row["replace_seconds"] = round(time.monotonic() - begin, 3)
        print(json.dumps(row), flush=True)
    finally:
        command(*kubectl, "delete", "namespace", name, "--wait=false")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cluster", help="name of a disposable single-node kind cluster")
    parser.add_argument("image", help="local WAS runtime image already loaded into kind")
    parser.add_argument("--samples", type=int, default=50000)
    args = parser.parse_args()
    if not re.fullmatch("[a-z0-9-]+", args.cluster) or not 10000 <= args.samples <= 1000000:
        parser.error("invalid cluster name or sample count")
    exercise(args)
