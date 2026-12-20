"""Run network tests on an isolated Docker bridge with no published ports."""
import argparse
from contextlib import ExitStack
import json
import secrets
import subprocess
import time

from workload import workload


def docker(*args, **kwargs):
    return subprocess.check_output(["docker", *args], text=True, **kwargs).strip()


def address(container):
    return docker("inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", container)


def full_ipc_directory(image):
    # Fill only a disposable 1 MiB mount. POSIX shared memory remains available.
    log = docker("run", "--rm", "--network", "none", "--tmpfs",
                 "/tmp/iceoryx2:rw,noexec,nosuid,nodev,size=1m,uid=10001,mode=0700",
                 "--entrypoint", "sh", image, "-ec",
                 "dd if=/dev/zero of=/tmp/iceoryx2/full bs=4096 count=256 status=none; "
                 "timeout 5 target/release/was-node examples/a.json 2>&1 && exit 1 || test $? = 1")
    if "cannot create IPC node for shm://a" not in log or "free space" not in log:
        raise RuntimeError(f"missing IPC storage diagnostic: {log}")
    print("IPC metadata exhaustion refused startup with a diagnostic", flush=True)


def tls(server, client, registration, burst=None):
    # Exchange only public certificates and test credentials over stdin.
    # Neither the Docker socket nor private keys are mounted in the peer.
    worker_ip = address(client) if registration else ""
    peer = ["docker", "exec", "-i", client, "python3", "tests/tls_peer.py", worker_ip]
    service = ["docker", "exec", "-i", server, "python3", "tests/remote-tls.py", address(server), worker_ip]
    timeout = 60
    if burst:
        samples, rate, budget_us = burst
        service.extend([str(samples), str(rate), str(budget_us)])
        timeout += 2*samples/rate + samples/30000
    with subprocess.Popen(peer, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as p:
        try:
            with subprocess.Popen(service, stdin=p.stdout, stdout=p.stdin) as s:
                p.stdout.close()
                p.stdin.close()
                try:
                    if p.wait(timeout=timeout) or s.wait(timeout=10):
                        raise RuntimeError("TLS exchange failed")
                finally:
                    if s.poll() is None:
                        s.kill()
        finally:
            if p.poll() is None:
                p.kill()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=["e2e", "perf", "isolation", "burst"])
    parser.add_argument("--samples", type=int, default=10000)
    parser.add_argument("--rate", type=int)
    parser.add_argument("--budget-us", type=int)
    args, extra = parser.parse_known_args()
    if args.budget_us is not None and (args.suite != "burst" or not 1 <= args.budget_us <= (2**63 - 1) // 1000):
        parser.error("--budget-us requires a burst run and a positive duration that fits in signed nanoseconds")
    if args.rate is not None and args.suite == "isolation":
        extra.extend(["--rate", str(args.rate)])
    elif args.rate is not None and (args.suite != "burst" or not 1 <= args.rate < 30000):
        parser.error("use --rate 1..29999 for burst runs")
    if extra and args.suite != "isolation":
        parser.error("unexpected arguments " + " ".join(extra))
    if not 1 <= args.samples <= 1000000:
        parser.error("samples must be between 1 and 1000000")

    with ExitStack() as cleanup:
        network = "was-test-" + secrets.token_hex(6)
        # A run owns its unique tag, even when two builds reuse the same image ID.
        image = network + ":integration"
        docker("build", "-q", "--target", "integration", "-t", image, ".")
        cleanup.callback(docker, "image", "rm", image)
        if args.suite == "e2e":
            full_ipc_directory(image)
        if args.suite == "isolation":
            cid = docker("run", "-d", "--network", "none", "--shm-size=256m", image)
            cleanup.callback(docker, "rm", "-f", cid)
            subprocess.run(["docker", "exec", cid, "python3", "tests/isolation_cost.py",
                            "--samples", str(args.samples), *extra], check=True)
            return
        docker("network", "create", "--internal", network)
        cleanup.callback(docker, "network", "rm", network)

        def start():
            cid = docker("run", "-d", "--network", network, "--shm-size=256m", image)
            cleanup.callback(docker, "rm", "-f", cid)
            return cid

        server, client = start(), start()
        if args.suite == "burst":
            tls(server, client, False, (args.samples, args.rate or 1000, args.budget_us or 0))
            print(docker("exec", client, "cat", "/tmp/was-burst.jsonl"))
            return
        endpoint = address(server) + ":8081"
        config = json.loads(docker("exec", server, "cat", "examples/a.json"))
        config.update(listen=endpoint, allow_anonymous=True)
        docker("exec", "-i", server, "sh", "-c", "cat > /tmp/worker.json", input=json.dumps(config))
        docker("exec", "-d", server, "sh", "-c",
               "exec target/release/was-node /tmp/worker.json 2>/tmp/worker.log")
        for _ in range(60):
            if docker("exec", client, "sh", "-c", 'target/was -node "$1" health 2>/dev/null || true',
                      "sh", endpoint) == "ok":
                break
            time.sleep(0.1)
        else:
            raise RuntimeError(docker("exec", server, "cat", "/tmp/worker.log"))

        if args.suite == "e2e":
            stats = docker("exec", "-i", client, "target/was-connector", "-target", endpoint,
                           "-function", "upper", "-abi", "bytes", input="one\ntwo\n")
            if json.loads(stats)["acked"] != 2:
                raise RuntimeError(stats)
            tls(server, client, False)
            tls(server, client, True)
            workload(server, client, address(server))
        result = docker("exec", client, "python3", "tests/remote.py", "--remote", endpoint,
                        "--remote-node", "a", "--bench-n", str(args.samples if args.suite == "perf" else 0))
        print(result)


if __name__ == "__main__":
    main()
